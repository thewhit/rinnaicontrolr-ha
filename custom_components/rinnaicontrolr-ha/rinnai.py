import asyncio
import json
import socket
import re
import time
import functools

from .const import LOGGER

PORT = 9798
BUFF_SIZE = 512
CONNECT_TIMEOUT = 5
BANNER_TIMEOUT = 2

def _serialized(func):
    """Run a client call under the per-client lock.

    The controller handles very few simultaneous TCP sessions, so polls,
    commands and maintenance retrievals must not overlap.
    """

    @functools.wraps(func)
    async def wrapper(self, *args, **kwargs):
        async with self._lock:
            return await func(self, *args, **kwargs)

    return wrapper


class WaterHeater(object):
    def __init__(self, host):
        self.host = host
        self._lock = asyncio.Lock()

    async def _exchange(self, command: bytes) -> str:
        """Send one command and return the reply, always closing the socket.

        Every wait is bounded, and the connection is closed in ``finally`` so a
        cancelled or failed call (e.g. during a network restart) can't leak a
        session on the controller, which only tolerates a few at once.
        """
        writer = None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(self.host, PORT), timeout=CONNECT_TIMEOUT
            )
            LOGGER.debug("Connection established")

            # The console may or may not send a banner; don't wait forever
            try:
                banner = await asyncio.wait_for(reader.read(1024), timeout=BANNER_TIMEOUT)
                LOGGER.debug(f"Initial data received: {banner.decode('utf-8', 'replace')}")
            except asyncio.TimeoutError:
                LOGGER.debug("No console banner received")

            writer.write(command)
            await writer.drain()

            chunks = []
            loop = asyncio.get_running_loop()
            begin = loop.time()
            hard_deadline = begin + 15
            while loop.time() < hard_deadline:
                if chunks and loop.time() - begin > 2:
                    break
                if not chunks and loop.time() - begin > 4:
                    break
                try:
                    data = await asyncio.wait_for(reader.read(8192), timeout=1)
                except asyncio.TimeoutError:
                    break
                if not data:  # peer closed the connection
                    break
                chunks.append(data.decode("utf-8", "replace"))
                begin = loop.time()
            return "".join(chunks)
        finally:
            if writer is not None:
                writer.close()
                try:
                    await asyncio.wait_for(writer.wait_closed(), timeout=2)
                except (asyncio.TimeoutError, OSError):
                    pass
            LOGGER.debug("Connection closed")

    @_serialized
    async def get_status(self):
        LOGGER.debug("Getting status from water heater")
        try:
            total_data = [await self._exchange(b'list\n')]

            status = self.parse_data(''.join(total_data))
            LOGGER.debug(f"Parsed status: {status}")

            return status

        except asyncio.TimeoutError:
            LOGGER.error("Timeout error")
        except ConnectionRefusedError:
            LOGGER.error("Connection refused error")
        except socket.error as e:
            LOGGER.error(f"Socket error: {e}")
        except Exception as e:
            LOGGER.error(f"An unexpected error occurred: {e}")

        return None
    
    @_serialized
    async def get_sysinfo(self):
        LOGGER.debug("Getting system info from water heater")
        try:
            total_data = [await self._exchange(b'sysinfo\n')]

            sysinfo = ''.join(total_data)
            LOGGER.debug(f"System info received: {sysinfo}")

            return json.loads(sysinfo)

        except asyncio.TimeoutError:
            LOGGER.error("Timeout error")
        except ConnectionRefusedError:
            LOGGER.error("Connection refused error")
        except socket.error as e:
            LOGGER.error(f"Socket error: {e}")
        except Exception as e:
            LOGGER.error(f"An unexpected error occurred: {e}")

        return None

    @staticmethod
    def parse_data(data):
        LOGGER.debug(f"Parsing data: {data}")
        key_value_pairs = {}
        value_pattern = re.compile(r'([^\s]+)')  # Pattern to match valid value before extra data
        number_pattern = re.compile(r'(\d+)')   # Pattern to match only numbers

        for line in str(data).split('\n'):  # ensure data is string
            LOGGER.debug(f"Parsing line: {line}")
            if ':' not in line:
                continue

            key, value = line.split(':', 1)
            key = key.strip()
            value = value.strip()

            # Skip empty keys
            if not key:
                continue

            # Specific handling for set_domestic_temperature to remove '+' and handle 'null'
            if key == "set_domestic_temperature":
                if isinstance(value, str) and 'null' in value.lower():
                    value = key_value_pairs.get("domestic_temperature", value)
                else:
                    match = number_pattern.search(value)
                    if match:
                        value = int(match.group(1))

            # Specific handling for schedule_holiday to remove '+' and '{70d}'
            elif key == "schedule_holiday":
                if isinstance(value, str):
                    value = value.replace("+", "").strip()
                    value = re.sub(r'\{.*?\}', '', value).strip()

            # General handling to remove extra data in parentheses, braces, and single quotes
            else:
                if isinstance(value, str):
                    match = value_pattern.search(value)
                    if match:
                        value = match.group(1).replace("'", "")

            # Convert 'null' to None
            if isinstance(value, str) and value.lower() == 'null':
                value = None
            # Convert numerical strings to integers or floats
            elif isinstance(value, str):
                if value.isdigit():
                    value = int(value)
                else:
                    try:
                        value = float(value)
                    except ValueError:
                        pass

            key_value_pairs[key] = value

        LOGGER.debug(f"Parsed key-value pairs: {key_value_pairs}")
        return key_value_pairs

    @_serialized
    async def set_temperature(self, temp: int):
        LOGGER.debug(f"Setting temperature to {temp}")
        try:
            total_data = [await self._exchange(bytes('set set_domestic_temperature ' + str(temp) + '\n', 'utf-8'))]

            request = ''.join(total_data)
            LOGGER.debug(f"Request response: {request}")

            pattern = r"#\? set 'set_domestic_temperature' to \d+ \(0x[0-9a-fA-F]+\)\n"
            if re.match(pattern, request):
                return json.loads('{"success": true}')
            else:
                return json.loads('{"success": false}')

        except asyncio.TimeoutError:
            LOGGER.error("Timeout error")
        except ConnectionRefusedError:
            LOGGER.error("Connection refused error")
        except socket.error as e:
            LOGGER.error(f"Socket error: {e}")
        except Exception as e:
            LOGGER.error(f"An unexpected error occurred: {e}")

        return None


    @_serialized
    async def start_recirculation(self, duration: int):
        LOGGER.debug(f"Starting recirculation for {duration} minutes")
        try:
            total_data = [await self._exchange(bytes('set recirculation_duration ' + str(duration) + '\n', 'utf-8'))]

            request = ''.join(total_data)
            LOGGER.debug(f"Request response: {request}")

            if request == "#? set 'set_recirculation_enabled' to true\n":
                return json.loads('{"success": true}')
            else:
                return json.loads('{"success": false}')

        except asyncio.TimeoutError:
            LOGGER.error("Timeout error")
        except ConnectionRefusedError:
            LOGGER.error("Connection refused error")
        except socket.error as e:
            LOGGER.error(f"Socket error: {e}")
        except Exception as e:
            LOGGER.error(f"An unexpected error occurred: {e}")

        return None


    @_serialized
    async def stop_recirculation(self):
        LOGGER.debug("Stopping recirculation")
        try:
            total_data = [await self._exchange(bytes('set set_recirculation_enabled false' + '\n', 'utf-8'))]

            request = ''.join(total_data)
            LOGGER.debug(f"Request response: {request}")

            if request == "#? set 'set_recirculation_enabled' to false\n":
                return json.loads('{"success": true}')
            else:
                return json.loads('{"success": false}')

        except asyncio.TimeoutError:
            LOGGER.error("Timeout error")
        except ConnectionRefusedError:
            LOGGER.error("Connection refused error")
        except socket.error as e:
            LOGGER.error(f"Socket error: {e}")
        except Exception as e:
            LOGGER.error(f"An unexpected error occurred: {e}")

        return None

    @_serialized
    async def vacation_mode_on(self):
        LOGGER.debug("Turning vacation mode on")
        try:
            total_data = [await self._exchange(bytes('set schedule_holiday true' + '\n', 'utf-8'))]

            request = ''.join(total_data)
            LOGGER.debug(f"Request response: {request}")

            if request == "#? set 'schedule_holiday' to true\n":
                return json.loads('{"success": true}')
            else:
                return json.loads('{"success": false}')

        except asyncio.TimeoutError:
            LOGGER.error("Timeout error")
        except ConnectionRefusedError:
            LOGGER.error("Connection refused error")
        except socket.error as e:
            LOGGER.error(f"Socket error: {e}")
        except Exception as e:
            LOGGER.error(f"An unexpected error occurred: {e}")

        return None

    @_serialized
    async def vacation_mode_off(self):
        LOGGER.debug("Turning vacation mode off")
        try:
            total_data = [await self._exchange(bytes('set schedule_holiday false' + '\n', 'utf-8'))]

            request = ''.join(total_data)
            LOGGER.debug(f"Request response: {request}")

            if request == "#? set 'schedule_holiday' to false\n":
                return json.loads('{"success": true}')
            else:
                return json.loads('{"success": false}')

        except asyncio.TimeoutError:
            LOGGER.error("Timeout error")
        except ConnectionRefusedError:
            LOGGER.error("Connection refused error")
        except socket.error as e:
            LOGGER.error(f"Socket error: {e}")
        except Exception as e:
            LOGGER.error(f"An unexpected error occurred: {e}")

        return None

    @_serialized
    async def turn_off(self):
        LOGGER.debug("Turning off water heater")
        try:
            total_data = [await self._exchange(bytes('set set_operation_enabled false' + '\n' ,'utf-8'))]

            request = ''.join(total_data)
            LOGGER.debug(f"Request response: {request}")

            if request == "#? set 'set_operation_enabled' to false\n":
                return json.loads('{"success": true}')
            else:
                return json.loads('{"success": false}')

        except asyncio.TimeoutError:
            LOGGER.error("Timeout error")
        except ConnectionRefusedError:
            LOGGER.error("Connection refused error")
        except socket.error as e:
            LOGGER.error(f"Socket error: {e}")
        except Exception as e:
            LOGGER.error(f"An unexpected error occurred: {e}")

        return None

    @_serialized
    async def turn_on(self):
        LOGGER.debug("Turning on water heater")
        try:
            total_data = [await self._exchange(bytes('set set_operation_enabled true' + '\n', 'utf-8'))]

            request = ''.join(total_data)
            LOGGER.debug(f"Request response: {request}")

            if request == "#? set 'set_operation_enabled' to true\n":
                return json.loads('{"success": true}')
            else:
                return json.loads('{"success": false}')

        except asyncio.TimeoutError:
            LOGGER.error("Timeout error")
        except ConnectionRefusedError:
            LOGGER.error("Connection refused error")
        except socket.error as e:
            LOGGER.error(f"Socket error: {e}")
        except Exception as e:
            LOGGER.error(f"An unexpected error occurred: {e}")

        return None

    @_serialized
    async def do_maintenance_retrieval(self):
        LOGGER.debug("Performing maintenance retrieval")
        try:
            total_data = [await self._exchange(bytes('set do_maintenance_retrieval true' + '\n', 'utf-8'))]

            request = ''.join(total_data)
            LOGGER.debug(f"Request response: {request}")

            if request == "#? set 'do_maintenance_retrieval' to true\n":
                return json.loads('{"success": true}')
            else:
                return json.loads('{"success": false}')

        except asyncio.TimeoutError:
            LOGGER.error("Timeout error")
        except ConnectionRefusedError:
            LOGGER.error("Connection refused error")
        except socket.error as e:
            LOGGER.error(f"Socket error: {e}")
        except Exception as e:
            LOGGER.error(f"An unexpected error occurred: {e}")

        return None
