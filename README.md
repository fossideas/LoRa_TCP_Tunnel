# lora_tunnel - full duplex TCP <-> LoRa serial tunnel

Same script on both machines. `pip install pyserial` (Python 3.8+).

```
# machine A: expose remote ssh on local port 2222
python3 lora_tunnel.py --port /dev/ttyUSB0 --listen 2222

# machine B: send what comes from the radio to the local ssh server
python3 lora_tunnel.py --port /dev/ttyUSB0 --connect 127.0.0.1:22
```
`ssh -p 2222 user@127.0.0.1` on machine A now reaches machine B's sshd.

Both options can be combined on the same node (tunnels in both directions), repeated, and mapped with service ids:

```
--listen 0.0.0.0:8080=1 --listen 2222        # [BIND:]PORT[=SERVICE]   default bind 127.0.0.1, default service 0
--connect 1=10.0.0.5:80 --connect 127.0.0.1:22   # [SERVICE=]HOST:PORT
```
The listening side only names a *service number*; the other side decides which host:port that number means
(so nobody on the radio channel can make your machine connect to arbitrary addresses).

# lora_tunnel_dual - full duplex TCP <-> LoRa tunnel, separate TX and RX serial ports

eByte Lora modules are not designed to work in full duplex, to have full duplex the best solution is use two modules by machine.
Same idea as `lora_tunnel.py`, but every machine has **two** serial ports: one used only to send, one used only to
receive. `pip install pyserial` (Python 3.8+).

```
# machine A: expose remote ssh on local port 2222
python3 lora_tunnel_dual.py --tx-port /dev/ttyUSB0 --rx-port /dev/ttyUSB1 --listen 2222  --baud 115200 --max-bps 30000

# machine B
python3 lora_tunnel_dual.py --tx-port /dev/ttyUSB1 --rx-port /dev/ttyUSB0 --connect 127.0.0.1:22 --baud 115200 --max-bps 30000

```

Radio wiring: A's TX module must reach B's RX module (channel X), B's TX module must reach A's RX module (channel Y).
Use two different channels/frequencies so the two directions never share the air.
Nothing is ever written to an RX port and nothing is ever read from a TX port.


## Where to get modules

eByte LoRa USB Module price is around $10 in several online shopping platforms. You also will need a USB-OTG adaptor to connnect to Android smartphones and tablets. 

https://s.click.aliexpress.com/e/_c3TWWnE5  
https://link.amazon/B0c1O40l5  
https://amzn.to/4lfsfea  

## Configuration of the modules

Check out this project https://github.com/fossideas/E22-900T22U

## Speed / link arguments
| option | default | meaning |
|---|---|---|
| `--baud` | 9600 | serial port speed |
| `--max-bps` | 4000 | max transmit rate of the node (all frames incl. ACKs) |
| `--bits-per-byte` | 10 | bits counted per byte for the cap (10 = line rate with start/stop, 8 = data bits only) |
| `--frame-size` | 240 | max packet size on the wire (header 7 + payload + CRC 2) |
| `--guard-ms` | 20 | gap between frames |
| `--window` | 16 | frames in flight per direction, 1..32 |
| `--ack-delay-ms` / `--ack-every` | 400 / 4 | delayed ACK |
| `--rto-ms` | 0 (auto) | initial retransmit timeout, then adapted from measured round trips |
| `--max-retries`, `--max-conns`, `--connect-timeout`, `--rtscts`, `--stats N`, `--log-level` | | see `--help` |

Example for a faster link: `--baud 115200 --max-bps 20000 --frame-size 240`.
Set the same `--max-bps` / `--frame-size` on both ends (they are the limits of what each node transmits).

## Protocol
`AA 55 | type | conn id | seq u16 | len | payload | CRC16-CCITT` - types OPEN, OPEN_ACK, DATA, ACK, FIN, RST.
Each direction of each connection has its own selective-repeat window; ACKs carry the first missing sequence number
plus a 32-bit bitmap of what was received after it, so only damaged/lost frames are re-sent. Timeouts are adaptive with
back-off and jitter, FIN gives TCP half-close semantics, RST aborts. No encryption or authentication.

## Contact
Send feedback and suggestions to fossideasdev@gmail.com
