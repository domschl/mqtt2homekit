import asyncio
import logging
import aiomqtt
import json
import os
import sys
import signal
import time
from typing import TypedDict, Any
from pyhap.accessory import Accessory, Bridge
from pyhap.accessory_driver import AccessoryDriver
from pyhap.const import (CATEGORY_SENSOR)

class SensorMeasurement(TypedDict):
    metric: float
    time: float

class SensorSensor(TypedDict):
    measurements: dict[str, SensorMeasurement]

class SensorSensors(TypedDict):
    """Represents the structure of a device."""
    sensors: dict[str, SensorSensor]

class SensorDevices(TypedDict):
    """Represents the structure of the sensors_data dictionary."""
    devices: dict[str, SensorSensors]

class HomeKitSensorUpdater(TypedDict):
    device: str
    sensor: str
    measurement: str
    last_update: float
    min_delay: float
    action: Any
    

class TemperatureSensor(Accessory):
    category = CATEGORY_SENSOR

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.log = logging.getLogger("TemperatureSensor")
        self.serv_temp = self.add_preload_service('TemperatureSensor')
        self.current_value = 0.0
        self.char_temp = self.serv_temp.configure_char('CurrentTemperature')

    def set_current_value(self, value:float):
        self.current_value = value
        self.char_temp.set_value(self.current_value)

class HumiditySensor(Accessory):
    category = CATEGORY_SENSOR

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.log = logging.getLogger("HumiditySensor")
        self.serv_humidity = self.add_preload_service('HumiditySensor')
        self.current_value = 0.0
        self.char_humidity = self.serv_humidity.configure_char('CurrentRelativeHumidity')

    def set_current_value(self, value:float):
        self.current_value = value
        self.char_humidity.set_value(self.current_value)

class LightSensor(Accessory):
    category = CATEGORY_SENSOR

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.log = logging.getLogger("LightSensor")
        self.serv_light = self.add_preload_service('LightSensor')
        self.current_value = 0.0
        self.char_light = self.serv_light.configure_char('CurrentAmbientLightLevel')

    def set_current_value(self, value:float):
        self.current_value = value
        self.char_light.set_value(self.current_value)

class HomeKitSender:
    def __init__(self, config: 'HomeKitConfig'):
        self.log = logging.getLogger("HomeKitSender")
        self.driver = AccessoryDriver(
            port=config['port'], 
            persist_file=config['persist_file'], 
            loop=asyncio.get_running_loop()
        )
        self.bridge = Bridge(self.driver, config['bridge_name'])

    def add_accessories(self, accessories: list[Accessory]):
        for accessory in accessories:
            self.bridge.add_accessory(accessory)
        self.driver.add_accessory(accessory=self.bridge)


class MqttReceiver:
    def __init__(self, host: str, port: int, topic_list: list[str]) -> None:
        self.log = logging.getLogger("MqttReceiver")
        self.host = host
        self.port = port
        self.topic_list = topic_list
        self.sensors_data: SensorDevices = {
            "devices": {}
        }

    async def mqtt_receiver(self, actions: list[HomeKitSensorUpdater]) -> None:
        target_keys = {(a['device'], a['sensor'], a['measurement']) for a in actions}
        target_devices = {a['device'] for a in actions}

        while True:
            try:
                async with aiomqtt.Client(hostname=self.host, port=self.port) as client:
                    for topic in self.topic_list:
                        await client.subscribe(topic)
                    self.log.info(f"Connected to '{self.host}:{self.port}' and subscribed to {', '.join(self.topic_list)}")

                    async for message in client.messages:
                        topic = str(message.topic)
                        try:
                            payload = message.payload.decode() if isinstance(message.payload, (bytes, bytearray)) else str(message.payload)
                        except (UnicodeDecodeError, AttributeError):
                            continue
                        
                        # Expected format:
                        # omu/<device>/<sensor>/.../<metric>
                        # blegate/<gateway>/<location>/sensor/<metric>
                        parts = topic.split('/')
                        if len(parts) >= 5:
                            if parts[0] == "omu":
                                device = parts[1]
                                sensor = parts[2]
                                measurement = parts[4]
                            elif parts[0] == "blegate":
                                device = parts[2]
                                sensor = parts[1]
                                measurement = parts[4]
                            else:
                                continue

                            if device in target_devices:
                                is_target = (device, sensor, measurement) in target_keys
                                try:
                                    value = float(payload)
                                except ValueError:
                                    if is_target:
                                        self.log.warning(f"Could not parse float value for configured sensor {topic}: {payload}")
                                    else:
                                        self.log.debug(f"Ignoring non-numeric payload for topic {topic}: {payload}")
                                    continue
                                
                                # Initialize structures if missing
                                if device not in self.sensors_data['devices']:
                                    self.sensors_data['devices'][device] = {'sensors': {}}
                                if sensor not in self.sensors_data['devices'][device]['sensors']:
                                    self.sensors_data['devices'][device]['sensors'][sensor] = {'measurements': {}}
                                
                                cur_time = time.time()
                                self.sensors_data['devices'][device]['sensors'][sensor]['measurements'][measurement] = {
                                    'metric': value,
                                    'time': cur_time
                                }
                                
                                for action in actions:
                                    if (action['device'] == device and 
                                        action['sensor'] == sensor and 
                                        action['measurement'] == measurement):
                                        if cur_time - action['last_update'] > action['min_delay']:
                                            self.log.info(f"Updating {device}/{sensor}/{measurement} to {value}")
                                            action['action'](value)
                                            action['last_update'] = cur_time
            except aiomqtt.MqttError as exc:
                self.log.error(f"MQTT connection error: {exc}. Retrying in 5 seconds...")
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                self.log.info("MQTT receiver shutting down...")
                break
            except Exception as exc:
                self.log.error(f"Unexpected error in MQTT receiver: {exc}. Retrying in 5 seconds...")
                await asyncio.sleep(5)
                

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SensorConfig(TypedDict):
    sensor_type: str
    device: str
    sensor: str
    measurement: str
    name: str
    min_delay: float
    
class MqttConfig(TypedDict):
    host: str
    port: int
    topic_list: list[str]

class HomeKitConfig(TypedDict):
    port: int
    persist_file: str
    bridge_name: str

class Config(TypedDict):
    mqtt: MqttConfig
    homekit: HomeKitConfig
    sensors: list[SensorConfig]

def create_default_config() -> Config:
    return {
        'mqtt': {
            'host': 'localhost',
            'port': 1883,
            'topic_list': ["omu/#"],
        },
        'homekit': {
            'port': 51826,
            'persist_file': 'home.state',
            'bridge_name': 'Bridge',
        },
        'sensors': [
            {
                'sensor_type': "TEMPERATURE",
                'name': 'DefaultTemperature',
                'device': 'example-device',
                'sensor': 'sensor-1',
                'measurement': 'temperature',
                'min_delay': 30.0,
            },
        ]
    }

async def main():
    config_dir = os.path.expanduser("~/.config/mqtt2homekit")
    config_path = os.path.join(config_dir, "config.json")
    
    if os.path.exists(config_path):
        with open(config_path, 'r') as f:
            config: Config = json.load(f)
    else:
        logger.info(f"Config not found at {config_path}, creating default config.")
        os.makedirs(config_dir, exist_ok=True)
        config = create_default_config()
        with open(config_path, 'w') as f:
            json.dump(config, f, indent=4)

    hks = HomeKitSender(config['homekit'])
    
    actions: list[HomeKitSensorUpdater] = []
    
    for s_conf in config['sensors']:
        if s_conf['sensor_type'] == "TEMPERATURE":
            acc = TemperatureSensor(hks.driver, s_conf['name'])
        elif s_conf['sensor_type'] == "HUMIDITY":
            acc = HumiditySensor(hks.driver, s_conf['name'])
        elif s_conf['sensor_type'] == "LIGHT":
            acc = LightSensor(hks.driver, s_conf['name'])
        else:
            logger.error(f"Unknown sensor type: {s_conf['sensor_type']}")
            continue
            
        hks.add_accessories([acc])
        actions.append({
            'device': s_conf['device'],
            'sensor': s_conf['sensor'],
            'measurement': s_conf['measurement'],
            'last_update': 0.0,
            'min_delay': s_conf['min_delay'],
            'action': acc.set_current_value
        })
    
    logger.info("Starting HomeKit and MQTT tasks")
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    def stop_signal_handler() -> None:
        logger.info("Termination signal received. Initiating graceful shutdown...")
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_signal_handler)
        except NotImplementedError:
            pass

    hk_task = asyncio.create_task(hks.driver.async_start())
    
    mr = MqttReceiver(config['mqtt']['host'], config['mqtt']['port'], config['mqtt']['topic_list'])
    mq_task = asyncio.create_task(mr.mqtt_receiver(actions))
    
    try:
        await stop_event.wait()
    except asyncio.CancelledError:
        pass
    finally:
        logger.info("Shutting down MQTT receiver task...")
        mq_task.cancel()
        await asyncio.gather(mq_task, return_exceptions=True)

        logger.info("Stopping HomeKit driver...")
        await hks.driver.async_stop()

        hk_task.cancel()
        await asyncio.gather(hk_task, return_exceptions=True)
        logger.info("Shutdown complete.")

if __name__ == "__main__":

    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Exited.")
