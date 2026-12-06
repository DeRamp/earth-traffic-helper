"""Earth Traffic helper: sends Earth Traffic's in-game bug reports and opt-in stats over HTTPS.

BeamNG.drive's Lua cannot reach the internet (its sockets only reach this computer, with no HTTPS), so the mod talks to
this program on 127.0.0.1 and this program talks to the stats server (earth-rally-stats, which Earth Traffic shares
with Earth Rally). One file, Python's standard library only, so BeamNG.Earth's Add-ons page can run it with its own
Python (add-on kind "companion"). No GitHub token is here or in the mod: the server holds it.

    python earth_traffic_helper.py [--port 47821] [--server URL] [--data DIR]

The mod's side is hwTraffic/helper.lua. Each line it sends is one JSON request, {"id": n, "op": ..., ...}; each line
back is the answer, {"id": n, "ok": true | false, ...}. Ops:

    hello                     -> {version, server, queued}
    report {report, screenshot}
                              -> {status: issue | comment | inbox | queued, issue}  (the report sent, or kept to send)
    stats {events}            -> {} once the server took them; {queued: true} when it could not be reached

A report is the game's cleaned report (text, versions, situation, errors) plus `bundle`, the private part (log tails,
GPS when the player ticked it). `screenshot` is the path of a JPEG the game saved under its user folder; it is read
here, put in the bundle, and the bundle is gzipped and sent. Anything not sent is kept in DATA/queue/ and sent again
every RETRY_S while this runs. DATA is ~/.earth_traffic_helper. DATA/reporter.txt holds a random number sent with
reports only, so the server can hold each player to a few reports a day; it is never sent with stats.
"""
import argparse
import base64
import gzip
import json
import logging
import math
import os
import re
import secrets
import socketserver
import ssl
import struct
import sys
import threading
import time
import urllib.error
import urllib.request

VERSION = "1.0.2"
DEFAULT_PORT = 47821                  # (Earth Rally's helper is 47820)
DEFAULT_SERVER = os.environ.get("EARTH_TRAFFIC_SERVER", "https://earth-rally-stats.station68.workers.dev")
BRIDGE_COLLECTOR_URL = os.environ.get(
    "EARTH_BRIDGE_COLLECTOR_URL",
    "https://beamng-earth-bridge-rail-fixes.yourlocalpcgamer.workers.dev/report",
)
HTTP_TIMEOUT_S = 30
RETRY_S = 300
LINE_MAX = 8 << 20
BUNDLE_MAX = 1000 * 1024              # gzip bytes (the server takes up to 1 MiB)
SHOT_MAX = 2 << 20                    # a screenshot file bigger than this is left out
BRIDGE_SHOT_MAX = int(1.45 * 1024 * 1024)
QUEUE_MAX = 100
MAX_TRIES = 20
STATS_MAX = 50
HEX32 = re.compile(r"^[0-9a-f]{32}$")
BRIDGE_STATES = ("active", "installed_disabled", "not_installed", "unknown")
_JPEG_STANDALONE_MARKERS = frozenset({0x01, 0xD0, 0xD1, 0xD2, 0xD3, 0xD4, 0xD5, 0xD6, 0xD7, 0xD8})

log = logging.getLogger("earth_traffic_helper")

# Roots the server's certificates come from, used only when the PC's own stores fail the check (copied from Earth
# Rally's helper, where an expired same-name root in Windows broke Python's check: Earth Rally #81).
OWN_ROOTS = """-----BEGIN CERTIFICATE-----
MIIFazCCA1OgAwIBAgIRAIIQz7DSQONZRGPgu2OCiwAwDQYJKoZIhvcNAQELBQAw
TzELMAkGA1UEBhMCVVMxKTAnBgNVBAoTIEludGVybmV0IFNlY3VyaXR5IFJlc2Vh
cmNoIEdyb3VwMRUwEwYDVQQDEwxJU1JHIFJvb3QgWDEwHhcNMTUwNjA0MTEwNDM4
WhcNMzUwNjA0MTEwNDM4WjBPMQswCQYDVQQGEwJVUzEpMCcGA1UEChMgSW50ZXJu
ZXQgU2VjdXJpdHkgUmVzZWFyY2ggR3JvdXAxFTATBgNVBAMTDElTUkcgUm9vdCBY
MTCCAiIwDQYJKoZIhvcNAQEBBQADggIPADCCAgoCggIBAK3oJHP0FDfzm54rVygc
h77ct984kIxuPOZXoHj3dcKi/vVqbvYATyjb3miGbESTtrFj/RQSa78f0uoxmyF+
0TM8ukj13Xnfs7j/EvEhmkvBioZxaUpmZmyPfjxwv60pIgbz5MDmgK7iS4+3mX6U
A5/TR5d8mUgjU+g4rk8Kb4Mu0UlXjIB0ttov0DiNewNwIRt18jA8+o+u3dpjq+sW
T8KOEUt+zwvo/7V3LvSye0rgTBIlDHCNAymg4VMk7BPZ7hm/ELNKjD+Jo2FR3qyH
B5T0Y3HsLuJvW5iB4YlcNHlsdu87kGJ55tukmi8mxdAQ4Q7e2RCOFvu396j3x+UC
B5iPNgiV5+I3lg02dZ77DnKxHZu8A/lJBdiB3QW0KtZB6awBdpUKD9jf1b0SHzUv
KBds0pjBqAlkd25HN7rOrFleaJ1/ctaJxQZBKT5ZPt0m9STJEadao0xAH0ahmbWn
OlFuhjuefXKnEgV4We0+UXgVCwOPjdAvBbI+e0ocS3MFEvzG6uBQE3xDk3SzynTn
jh8BCNAw1FtxNrQHusEwMFxIt4I7mKZ9YIqioymCzLq9gwQbooMDQaHWBfEbwrbw
qHyGO0aoSCqI3Haadr8faqU9GY/rOPNk3sgrDQoo//fb4hVC1CLQJ13hef4Y53CI
rU7m2Ys6xt0nUW7/vGT1M0NPAgMBAAGjQjBAMA4GA1UdDwEB/wQEAwIBBjAPBgNV
HRMBAf8EBTADAQH/MB0GA1UdDgQWBBR5tFnme7bl5AFzgAiIyBpY9umbbjANBgkq
hkiG9w0BAQsFAAOCAgEAVR9YqbyyqFDQDLHYGmkgJykIrGF1XIpu+ILlaS/V9lZL
ubhzEFnTIZd+50xx+7LSYK05qAvqFyFWhfFQDlnrzuBZ6brJFe+GnY+EgPbk6ZGQ
3BebYhtF8GaV0nxvwuo77x/Py9auJ/GpsMiu/X1+mvoiBOv/2X/qkSsisRcOj/KK
NFtY2PwByVS5uCbMiogziUwthDyC3+6WVwW6LLv3xLfHTjuCvjHIInNzktHCgKQ5
ORAzI4JMPJ+GslWYHb4phowim57iaztXOoJwTdwJx4nLCgdNbOhdjsnvzqvHu7Ur
TkXWStAmzOVyyghqpZXjFaH3pO3JLF+l+/+sKAIuvtd7u+Nxe5AW0wdeRlN8NwdC
jNPElpzVmbUq4JUagEiuTDkHzsxHpFKVK7q4+63SM1N95R1NbdWhscdCb+ZAJzVc
oyi3B43njTOQ5yOf+1CceWxG1bQVs5ZufpsMljq4Ui0/1lvh+wjChP4kqKOJ2qxq
4RgqsahDYVvTH9w7jXbyLeiNdd8XM2w9U/t7y0Ff/9yi0GE44Za4rF2LN9d11TPA
mRGunUHBcnWEvgJBQl9nJEiU0Zsnvgc/ubhPgXRR4Xq37Z0j4r7g1SgEEzwxA57d
emyPxgcYxn/eR44/KJ4EBs+lVDR3veyJm+kXQ99b21/+jh5Xos1AnX5iItreGCc=
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIICGzCCAaGgAwIBAgIQQdKd0XLq7qeAwSxs6S+HUjAKBggqhkjOPQQDAzBPMQsw
CQYDVQQGEwJVUzEpMCcGA1UEChMgSW50ZXJuZXQgU2VjdXJpdHkgUmVzZWFyY2gg
R3JvdXAxFTATBgNVBAMTDElTUkcgUm9vdCBYMjAeFw0yMDA5MDQwMDAwMDBaFw00
MDA5MTcxNjAwMDBaME8xCzAJBgNVBAYTAlVTMSkwJwYDVQQKEyBJbnRlcm5ldCBT
ZWN1cml0eSBSZXNlYXJjaCBHcm91cDEVMBMGA1UEAxMMSVNSRyBSb290IFgyMHYw
EAYHKoZIzj0CAQYFK4EEACIDYgAEzZvVn4CDCuwJSvMWSj5cz3es3mcFDR0HttwW
+1qLFNvicWDEukWVEYmO6gbf9yoWHKS5xcUy4APgHoIYOIvXRdgKam7mAHf7AlF9
ItgKbppbd9/w+kHsOdx1ymgHDB/qo0IwQDAOBgNVHQ8BAf8EBAMCAQYwDwYDVR0T
AQH/BAUwAwEB/zAdBgNVHQ4EFgQUfEKWrt5LSDv6kviejM9ti6lyN5UwCgYIKoZI
zj0EAwMDaAAwZQIwe3lORlCEwkSHRhtFcP9Ymd70/aTSVaYgLXTWNLxBo1BfASdW
tL4ndQavEi51mI38AjEAi/V3bNTIZargCyzuFJ0nN6T5U6VR5CmD1/iQMVtCnwr1
/q4AaOeMSQ+2b1tbFfLn
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIIB2TCCAWCgAwIBAgIRAKQCa6LvbHwg1AR+XmWmk4AwCgYIKoZIzj0EAwMwLjEL
MAkGA1UEBhMCVVMxDTALBgNVBAoTBElTUkcxEDAOBgNVBAMTB1Jvb3QgWUUwHhcN
MjUwOTAzMDAwMDAwWhcNNDUwOTAyMjM1OTU5WjAuMQswCQYDVQQGEwJVUzENMAsG
A1UEChMESVNSRzEQMA4GA1UEAxMHUm9vdCBZRTB2MBAGByqGSM49AgEGBSuBBAAi
A2IABDwS/6vhrcVqcbBo+wgdI3fwn9x7DNJJOY/lTOti0vkwuRN87RhEhTH17E7X
yFjWsPYhIPt/wzOqxTd2b+4ZJNy9ID04YywF9U5zasDVyGSNErVNtz8uSGh5izW8
7j77GaNCMEAwDgYDVR0PAQH/BAQDAgEGMA8GA1UdEwEB/wQFMAMBAf8wHQYDVR0O
BBYEFKPIJlqOoUzQNWP8myPIOq5W809WMAoGCCqGSM49BAMDA2cAMGQCMHhMr8N9
LdL1VQKs9BdV81r76eXRB6mtjuNjzk6/lBsPNToWLTDzGYgtQKO1jl63uAIwGV7m
onyF377c+MM1oqVNs17sgu7F9YKZwgLmVbeOMDbKAXHtKMDLbiGllCcs8f47
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIIFVzCCAz+gAwIBAgINAgPlk28xsBNJiGuiFzANBgkqhkiG9w0BAQwFADBHMQsw
CQYDVQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZpY2VzIExMQzEU
MBIGA1UEAxMLR1RTIFJvb3QgUjEwHhcNMTYwNjIyMDAwMDAwWhcNMzYwNjIyMDAw
MDAwWjBHMQswCQYDVQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZp
Y2VzIExMQzEUMBIGA1UEAxMLR1RTIFJvb3QgUjEwggIiMA0GCSqGSIb3DQEBAQUA
A4ICDwAwggIKAoICAQC2EQKLHuOhd5s73L+UPreVp0A8of2C+X0yBoJx9vaMf/vo
27xqLpeXo4xL+Sv2sfnOhB2x+cWX3u+58qPpvBKJXqeqUqv4IyfLpLGcY9vXmX7w
Cl7raKb0xlpHDU0QM+NOsROjyBhsS+z8CZDfnWQpJSMHobTSPS5g4M/SCYe7zUjw
TcLCeoiKu7rPWRnWr4+wB7CeMfGCwcDfLqZtbBkOtdh+JhpFAz2weaSUKK0Pfybl
qAj+lug8aJRT7oM6iCsVlgmy4HqMLnXWnOunVmSPlk9orj2XwoSPwLxAwAtcvfaH
szVsrBhQf4TgTM2S0yDpM7xSma8ytSmzJSq0SPly4cpk9+aCEI3oncKKiPo4Zor8
Y/kB+Xj9e1x3+naH+uzfsQ55lVe0vSbv1gHR6xYKu44LtcXFilWr06zqkUspzBmk
MiVOKvFlRNACzqrOSbTqn3yDsEB750Orp2yjj32JgfpMpf/VjsPOS+C12LOORc92
wO1AK/1TD7Cn1TsNsYqiA94xrcx36m97PtbfkSIS5r762DL8EGMUUXLeXdYWk70p
aDPvOmbsB4om3xPXV2V4J95eSRQAogB/mqghtqmxlbCluQ0WEdrHbEg8QOB+DVrN
VjzRlwW5y0vtOUucxD/SVRNuJLDWcfr0wbrM7Rv1/oFB2ACYPTrIrnqYNxgFlQID
AQABo0IwQDAOBgNVHQ8BAf8EBAMCAYYwDwYDVR0TAQH/BAUwAwEB/zAdBgNVHQ4E
FgQU5K8rJnEaK0gnhS9SZizv8IkTcT4wDQYJKoZIhvcNAQEMBQADggIBAJ+qQibb
C5u+/x6Wki4+omVKapi6Ist9wTrYggoGxval3sBOh2Z5ofmmWJyq+bXmYOfg6LEe
QkEzCzc9zolwFcq1JKjPa7XSQCGYzyI0zzvFIoTgxQ6KfF2I5DUkzps+GlQebtuy
h6f88/qBVRRiClmpIgUxPoLW7ttXNLwzldMXG+gnoot7TiYaelpkttGsN/H9oPM4
7HLwEXWdyzRSjeZ2axfG34arJ45JK3VmgRAhpuo+9K4l/3wV3s6MJT/KYnAK9y8J
ZgfIPxz88NtFMN9iiMG1D53Dn0reWVlHxYciNuaCp+0KueIHoI17eko8cdLiA6Ef
MgfdG+RCzgwARWGAtQsgWSl4vflVy2PFPEz0tv/bal8xa5meLMFrUKTX5hgUvYU/
Z6tGn6D/Qqc6f1zLXbBwHSs09dR2CQzreExZBfMzQsNhFRAbd03OIozUhfJFfbdT
6u9AWpQKXCBfTkBdYiJ23//OYb2MI3jSNwLgjt7RETeJ9r/tSQdirpLsQBqvFAnZ
0E6yove+7u7Y/9waLd64NnHi/Hm3lCXRSHNboTXns5lndcEZOitHTtNCjv0xyBZm
2tIMPNuzjsmhDYAPexZ3FL//2wmUspO8IFgV6dtxQ/PeEMMA3KgqlbbC1j+Qa3bb
bP6MvPJwNQzcmRk13NfIRmPVNnGuV/u3gm3c
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIIFVzCCAz+gAwIBAgINAgPlrsWNBCUaqxElqjANBgkqhkiG9w0BAQwFADBHMQsw
CQYDVQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZpY2VzIExMQzEU
MBIGA1UEAxMLR1RTIFJvb3QgUjIwHhcNMTYwNjIyMDAwMDAwWhcNMzYwNjIyMDAw
MDAwWjBHMQswCQYDVQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZp
Y2VzIExMQzEUMBIGA1UEAxMLR1RTIFJvb3QgUjIwggIiMA0GCSqGSIb3DQEBAQUA
A4ICDwAwggIKAoICAQDO3v2m++zsFDQ8BwZabFn3GTXd98GdVarTzTukk3LvCvpt
nfbwhYBboUhSnznFt+4orO/LdmgUud+tAWyZH8QiHZ/+cnfgLFuv5AS/T3KgGjSY
6Dlo7JUle3ah5mm5hRm9iYz+re026nO8/4Piy33B0s5Ks40FnotJk9/BW9BuXvAu
MC6C/Pq8tBcKSOWIm8Wba96wyrQD8Nr0kLhlZPdcTK3ofmZemde4wj7I0BOdre7k
RXuJVfeKH2JShBKzwkCX44ofR5GmdFrS+LFjKBC4swm4VndAoiaYecb+3yXuPuWg
f9RhD1FLPD+M2uFwdNjCaKH5wQzpoeJ/u1U8dgbuak7MkogwTZq9TwtImoS1mKPV
+3PBV2HdKFZ1E66HjucMUQkQdYhMvI35ezzUIkgfKtzra7tEscszcTJGr61K8Yzo
dDqs5xoic4DSMPclQsciOzsSrZYuxsN2B6ogtzVJV+mSSeh2FnIxZyuWfoqjx5RW
Ir9qS34BIbIjMt/kmkRtWVtd9QCgHJvGeJeNkP+byKq0rxFROV7Z+2et1VsRnTKa
G73VululycslaVNVJ1zgyjbLiGH7HrfQy+4W+9OmTN6SpdTi3/UGVN4unUu0kzCq
gc7dGtxRcw1PcOnlthYhGXmy5okLdWTK1au8CcEYof/UVKGFPP0UJAOyh9OktwID
AQABo0IwQDAOBgNVHQ8BAf8EBAMCAYYwDwYDVR0TAQH/BAUwAwEB/zAdBgNVHQ4E
FgQUu//KjiOfT5nK2+JopqUVJxce2Q4wDQYJKoZIhvcNAQEMBQADggIBAB/Kzt3H
vqGf2SdMC9wXmBFqiN495nFWcrKeGk6c1SuYJF2ba3uwM4IJvd8lRuqYnrYb/oM8
0mJhwQTtzuDFycgTE1XnqGOtjHsB/ncw4c5omwX4Eu55MaBBRTUoCnGkJE+M3DyC
B19m3H0Q/gxhswWV7uGugQ+o+MePTagjAiZrHYNSVc61LwDKgEDg4XSsYPWHgJ2u
NmSRXbBoGOqKYcl3qJfEycel/FVL8/B/uWU9J2jQzGv6U53hkRrJXRqWbTKH7QMg
yALOWr7Z6v2yTcQvG99fevX4i8buMTolUVVnjWQye+mew4K6Ki3pHrTgSAai/Gev
HyICc/sgCq+dVEuhzf9gR7A/Xe8bVr2XIZYtCtFenTgCR2y59PYjJbigapordwj6
xLEokCZYCDzifqrXPW+6MYgKBesntaFJ7qBFVHvmJ2WZICGoo7z7GJa7Um8M7YNR
TOlZ4iBgxcJlkoKM8xAfDoqXvneCbT+PHV28SSe9zE8P4c52hgQjxcCMElv924Sg
JPFI/2R80L5cFtHvma3AH/vLrrw4IgYmZNralw4/KBVEqE8AyvCazM90arQ+POuV
7LXTWtiBmelDGDfrs7vRWGJB82bSj6p4lVQgw1oudCvV0b4YacCs1aTPObpRhANl
6WLAYv7YTVWW4tAR+kg0Eeye7QUd5MjWHYbL
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIICCTCCAY6gAwIBAgINAgPluILrIPglJ209ZjAKBggqhkjOPQQDAzBHMQswCQYD
VQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZpY2VzIExMQzEUMBIG
A1UEAxMLR1RTIFJvb3QgUjMwHhcNMTYwNjIyMDAwMDAwWhcNMzYwNjIyMDAwMDAw
WjBHMQswCQYDVQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZpY2Vz
IExMQzEUMBIGA1UEAxMLR1RTIFJvb3QgUjMwdjAQBgcqhkjOPQIBBgUrgQQAIgNi
AAQfTzOHMymKoYTey8chWEGJ6ladK0uFxh1MJ7x/JlFyb+Kf1qPKzEUURout736G
jOyxfi//qXGdGIRFBEFVbivqJn+7kAHjSxm65FSWRQmx1WyRRK2EE46ajA2ADDL2
4CejQjBAMA4GA1UdDwEB/wQEAwIBhjAPBgNVHRMBAf8EBTADAQH/MB0GA1UdDgQW
BBTB8Sa6oC2uhYHP0/EqEr24Cmf9vDAKBggqhkjOPQQDAwNpADBmAjEA9uEglRR7
VKOQFhG/hMjqb2sXnh5GmCCbn9MN2azTL818+FsuVbu/3ZL3pAzcMeGiAjEA/Jdm
ZuVDFhOD3cffL74UOO0BzrEXGhF16b0DjyZ+hOXJYKaV11RZt+cRLInUue4X
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
MIICCTCCAY6gAwIBAgINAgPlwGjvYxqccpBQUjAKBggqhkjOPQQDAzBHMQswCQYD
VQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZpY2VzIExMQzEUMBIG
A1UEAxMLR1RTIFJvb3QgUjQwHhcNMTYwNjIyMDAwMDAwWhcNMzYwNjIyMDAwMDAw
WjBHMQswCQYDVQQGEwJVUzEiMCAGA1UEChMZR29vZ2xlIFRydXN0IFNlcnZpY2Vz
IExMQzEUMBIGA1UEAxMLR1RTIFJvb3QgUjQwdjAQBgcqhkjOPQIBBgUrgQQAIgNi
AATzdHOnaItgrkO4NcWBMHtLSZ37wWHO5t5GvWvVYRg1rkDdc/eJkTBa6zzuhXyi
QHY7qca4R9gq55KRanPpsXI5nymfopjTX15YhmUPoYRlBtHci8nHc8iMai/lxKvR
HYqjQjBAMA4GA1UdDwEB/wQEAwIBhjAPBgNVHRMBAf8EBTADAQH/MB0GA1UdDgQW
BBSATNbrdP9JNqPV2Py1PsVq8JQdjDAKBggqhkjOPQQDAwNpADBmAjEA6ED/g94D
9J+uHXqnLrmvT/aDHQ4thQEd0dlq7A/Cr8deVl5c1RxYIigL9zC2L7F8AjEA8GE8
p/SgguMh1YQdc4acLa/KNJvxn7kjNuK8YAOdgLOaVsjh4rsUecrNIdSUtUlD
-----END CERTIFICATE-----
"""

# A last pass over everything that leaves this PC (the game cleans first): user names in paths, emails, IPs.
_CLEAN = [
    (re.compile(r"([A-Za-z]:[\\/]+Users[\\/]+)[^\\/\s\"']+", re.I), r"\1<user>"),
    (re.compile(r"(/(?:home|Users)/)[^/\s\"']+"), r"\1<user>"),
    # (only from the start of a run of name characters: from every position of a long run, e.g. a base64 blob in a
    # log, the search took seconds per 10 KB and minutes for a whole log: issue #80, the second report "hung")
    (re.compile(r"(?<![\w.+-])[\w.+-]+@[\w-]+\.[\w.-]+"), "<email>"),
    # (an IPv4 address; not a version number: one starting with 0 such as BeamNG's 0.40.6.0, or right after a letter
    # or dot, as scrub.lua does in the game)
    (re.compile(r"(?<![\w.])(?!0\.)(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b(?!\.\d)"), "<ip>"),
    (re.compile(r"\b7656119\d{10}\b"), "<steamid>"),
]


def clean(text):
    for rx, sub in _CLEAN:
        text = rx.sub(sub, text)
    return text


def clean_tree(v):
    if isinstance(v, str):
        return clean(v)
    if isinstance(v, list):
        return [clean_tree(x) for x in v]
    if isinstance(v, dict):
        return {k: clean_tree(x) for k, x in v.items()}
    return v


def _strip_jpeg_metadata(data):
    """Strip JPEG APP0..APP15 and COM metadata markers while preserving image data."""
    if not isinstance(data, (bytes, bytearray)) or len(data) < 4 or data[:2] != b"\xff\xd8":
        raise ValueError("Not a JPEG byte stream")
    n = len(data)
    out = bytearray(b"\xff\xd8")
    pos = 2
    saw_eoi = False
    while pos < n:
        if data[pos] != 0xFF:
            raise ValueError("Expected JPEG marker")
        while pos < n and data[pos] == 0xFF:
            pos += 1
        if pos >= n:
            raise ValueError("Truncated JPEG marker")
        marker = data[pos]
        pos += 1
        if marker == 0x00:
            raise ValueError("Invalid JPEG marker 0xFF00")
        if marker == 0xD9:
            out.extend(b"\xff\xd9")
            saw_eoi = True
            break
        if marker in _JPEG_STANDALONE_MARKERS:
            out.append(0xFF)
            out.append(marker)
            continue
        if pos + 2 > n:
            raise ValueError("Truncated JPEG segment length")
        seg_len = struct.unpack_from(">H", data, pos)[0]
        if seg_len < 2 or pos + seg_len > n:
            raise ValueError("Invalid JPEG segment length")
        is_meta = (0xE0 <= marker <= 0xEF) or (marker == 0xFE)
        if not is_meta:
            out.append(0xFF)
            out.append(marker)
            out.extend(data[pos:pos + seg_len])
        pos += seg_len
        if marker == 0xDA:
            scan_start = pos
            while pos < n:
                idx = data.find(b"\xff", pos)
                if idx == -1 or idx + 1 >= n:
                    raise ValueError("Truncated JPEG scan data without EOI")
                nxt = data[idx + 1]
                if nxt == 0x00 or (0xD0 <= nxt <= 0xD7):
                    pos = idx + 2
                    continue
                out.extend(data[scan_start:idx])
                pos = idx
                break
            else:
                raise ValueError("Truncated JPEG scan data without EOI")
    if not saw_eoi:
        raise ValueError("JPEG missing EOI marker")
    return bytes(out)


class Helper:
    def __init__(self, server, data_dir, opener=None, bridge_url=None):
        self.server = (server or "").rstrip("/")
        self.bridge_url = (bridge_url if bridge_url is not None else BRIDGE_COLLECTOR_URL or "").strip()
        self.data = data_dir
        self.qdir = os.path.join(data_dir, "queue")
        os.makedirs(self.qdir, exist_ok=True)
        self.open = opener or self._urlopen
        self.own_roots = None
        self.lock = threading.Lock()
        self.reporter = self._reporter()

    # ---- files

    def _reporter(self):
        p = os.path.join(self.data, "reporter.txt")
        try:
            with open(p, encoding="utf-8") as f:
                r = f.read().strip()
            if HEX32.match(r):
                return r
        except OSError:
            pass
        r = secrets.token_hex(16)
        with open(p, "w", encoding="utf-8") as f:
            f.write(r)
        return r

    def tester(self):
        """The maintainer's own PCs: a file named `tester` in the data folder (or EARTH_TRAFFIC_TESTER=1) marks
        everything this helper sends as a test, which the stats page keeps apart from players. Read on every send,
        so making or deleting the file needs no restart."""
        if os.environ.get("EARTH_TRAFFIC_TESTER") == "1":
            return True
        return os.path.exists(os.path.join(self.data, "tester"))

    def queued(self):
        try:
            return sorted(n for n in os.listdir(self.qdir) if n.endswith(".json"))
        except OSError:
            return []

    def _keep(self, kind, key, item):
        names = self.queued()
        if len(names) >= QUEUE_MAX:
            log.warning("queue full: dropping the oldest, %s", names[0])
            self._drop(names[0])
        name = "%d-%s-%s.json" % (int(time.time() * 1000), kind, key)
        tmp = os.path.join(self.qdir, name + ".part")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"kind": kind, "tries": 0, "item": item}, f)
        os.replace(tmp, os.path.join(self.qdir, name))

    def _drop(self, name):
        try:
            os.remove(os.path.join(self.qdir, name))
        except OSError:
            pass

    # ---- network

    def post_url(self, url, body, include_test=True):
        """(status, answer); status 0 when the target URL could not be reached."""
        if not url:
            return 0, {"error": "no server is set (--server)"}
        if include_test and self.tester():
            body = dict(body, test=True)
        data = json.dumps(body, allow_nan=False).encode("utf-8")
        req = urllib.request.Request(url, data=data, method="POST",
                                     headers={"content-type": "application/json",
                                              "user-agent": "earth-traffic-helper/" + VERSION})
        try:
            with self.open(req, timeout=HTTP_TIMEOUT_S) as r:
                raw = r.read().decode("utf-8")
                return r.status, (json.loads(raw) if raw.strip() else {})
        except urllib.error.HTTPError as e:
            try:
                answer = json.loads(e.read().decode("utf-8") or "{}")
            except ValueError:
                answer = {}
            answer.setdefault("error", "server answered %d" % e.code)
            return e.code, answer
        except (urllib.error.URLError, OSError, ValueError) as e:
            return 0, {"error": "the server cannot be reached (%s)" % getattr(e, "reason", e)}

    def post(self, path, body):
        """(status, answer); status 0 when the server could not be reached."""
        if not self.server:
            return 0, {"error": "no server is set (--server)"}
        return self.post_url(self.server + path, body, include_test=True)

    def _urlopen(self, req, timeout):
        try:
            return urllib.request.urlopen(req, timeout=timeout)
        except urllib.error.URLError as e:
            if not isinstance(e.reason, ssl.SSLCertVerificationError):
                raise
            log.warning("the PC's certificates failed the check (%s): trying the helper's own", e.reason)
        if self.own_roots is None:
            self.own_roots = ssl.create_default_context(cadata=OWN_ROOTS)
        return urllib.request.urlopen(req, timeout=timeout, context=self.own_roots)

    # ---- reports

    def build_report(self, rep, screenshot=None):
        """The message the server takes: the report's fields, the reporter, and the bundle gzipped and base64ed."""
        if not isinstance(rep, dict) or not HEX32.match(str(rep.get("id", ""))):
            raise ValueError("a report needs its id")
        rep = clean_tree(rep)
        bundle = rep.pop("bundle", None) or {}
        if not isinstance(bundle, dict):
            bundle = {}
        if screenshot and rep.get("screenshot"):
            shot = self._read_shot(screenshot)
            if shot:
                bundle["screenshot_jpg_b64"] = shot
        out = dict(rep, app="traffic", reporter=self.reporter)
        packed = self._pack(bundle)
        if packed is not None:
            out["bundle"] = packed
        return out

    @staticmethod
    def _read_shot_bytes(path, max_bytes=SHOT_MAX):
        p = str(path)
        if not re.search(r"[\\/]hwTraffic[\\/]reports[\\/][0-9a-f]{32}\.jpe?g$", p, re.I):
            log.warning("screenshot path refused: %s", clean(p))
            return None
        try:
            if os.path.getsize(p) > max_bytes:
                return None
            with open(p, "rb") as f:
                return f.read()
        except OSError:
            return None

    @classmethod
    def _read_shot(cls, path):
        raw = cls._read_shot_bytes(path, SHOT_MAX)
        return base64.b64encode(raw).decode("ascii") if raw else None

    @classmethod
    def _read_bridge_shot(cls, path):
        raw = cls._read_shot_bytes(path, BRIDGE_SHOT_MAX)
        if not raw:
            return None
        try:
            raw = _strip_jpeg_metadata(raw)
        except ValueError:
            pass
        if len(raw) > BRIDGE_SHOT_MAX:
            return None
        return "data:image/jpeg;base64," + base64.b64encode(raw).decode("ascii")

    def build_bridge_report(self, rep, screenshot=None):
        """Build the JSON payload for the BeamNG.Earth Bridge Report Collector."""
        if not isinstance(rep, dict) or not HEX32.match(str(rep.get("id", ""))):
            raise ValueError("a report needs its id")
        rep = clean_tree(rep)
        bundle = rep.get("bundle") if isinstance(rep.get("bundle"), dict) else {}
        gps = bundle.get("gps") if isinstance(bundle.get("gps"), dict) else {}
        sit = bundle.get("situation") if isinstance(bundle.get("situation"), dict) else (
            rep.get("situation") if isinstance(rep.get("situation"), dict) else {}
        )
        bridge_meta = bundle.get("bridge") if isinstance(bundle.get("bridge"), dict) else {}

        raw_lat = gps.get("lat", rep.get("lat"))
        raw_lon = gps.get("lon", rep.get("lon"))
        try:
            lat = float(raw_lat)
            lon = float(raw_lon)
        except (TypeError, ValueError):
            raise ValueError("bridge reports require valid GPS coordinates")
        if not (math.isfinite(lat) and -90.0 <= lat <= 90.0 and math.isfinite(lon) and -180.0 <= lon <= 180.0):
            raise ValueError("bridge reports require valid GPS coordinates")

        text = str(rep.get("text") or "").strip()
        first_line = next((ln.strip() for ln in text.splitlines() if ln.strip()), "")
        summary = (first_line or f"In-game bridge report @ {lat:.5f}, {lon:.5f}")[:200]

        bf_installed = bool(rep.get("bridgeFixesInstalled"))
        bf_state = rep.get("bridgeFixesState")
        if bf_state not in BRIDGE_STATES:
            bf_state = "active" if bf_installed else "not_installed"

        out = {
            "lat": round(lat, 7),
            "lon": round(lon, 7),
            "kind": "bridge",
            "summary": summary,
            "addonId": "hwTraffic",
            "sourceMod": "hwTraffic",
            "bridgeFixesInstalled": bf_installed,
            "bridgeFixesState": bf_state,
        }
        if text:
            out["note"] = text[:2000]
        bf_ver = rep.get("bridgeFixesVersion")
        if isinstance(bf_ver, str) and bf_ver.strip():
            out["bridgeFixesVersion"] = bf_ver.strip()[:64]
        earth_ver = rep.get("earth") or sit.get("earth")
        if isinstance(earth_ver, str) and earth_ver.strip():
            out["earthVersion"] = earth_ver.strip()[:64]
        addon_ver = rep.get("mod")
        if isinstance(addon_ver, str) and addon_ver.strip():
            out["addonVersion"] = addon_ver.strip()[:64]
        anchor_id = bridge_meta.get("anchorId") or rep.get("anchorId")
        if isinstance(anchor_id, str) and anchor_id.strip():
            out["anchorId"] = anchor_id.strip()[:128]

        def _clamp_num(val, lo, hi):
            if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val)):
                return round(max(lo, min(hi, float(val))), 2)
            return None

        heading = _clamp_num(gps.get("heading", rep.get("headingDeg")), -360.0, 360.0)
        if heading is not None:
            out["headingDeg"] = heading
        alt_m = _clamp_num(gps.get("alt", rep.get("altM")), -1000.0, 100000.0)
        if alt_m is not None:
            out["altM"] = alt_m
        raw_speed_ms = bridge_meta.get("speedMs")
        if raw_speed_ms is None and isinstance(sit.get("speed_kmh"), (int, float)):
            raw_speed_ms = float(sit["speed_kmh"]) / 3.6
        speed_ms = _clamp_num(raw_speed_ms, -1000.0, 1000.0)
        if speed_ms is not None:
            out["speedMs"] = speed_ms

        cam = bridge_meta.get("camera")
        if isinstance(cam, dict):
            out["camera"] = cam

        nearest = {}
        for k, src_val in (
            ("map", rep.get("map")),
            ("vehicle", rep.get("vehicle")),
            ("region", rep.get("region") or sit.get("region")),
            ("corridor", sit.get("corridor") or sit.get("tier")),
            ("game", rep.get("game")),
        ):
            if isinstance(src_val, str) and src_val.strip():
                nearest[k] = src_val.strip()[:128]
        if nearest:
            out["nearest"] = nearest

        if screenshot and rep.get("screenshot"):
            shot_url = self._read_bridge_shot(screenshot)
            if shot_url:
                out["screenshot"] = shot_url
        return out

    def send_bridge_report(self, msg):
        st, a = self.post_url(self.bridge_url, msg, include_test=False)
        log.info("bridge report: server %s, %s%s", st or "unreachable", a.get("status") or a.get("error"),
                 " #%s" % (a.get("issue") or a.get("issueNumber")) if (a.get("issue") or a.get("issueNumber")) else "")
        if st in (200, 201) and a.get("ok"):
            return "sent", a
        if st == 429:
            return "limited", a
        if st == 0 or st >= 500:
            return "later", a
        return "refused", a

    @staticmethod
    def _pack(bundle):
        """gzip + base64 of the bundle, shrunk until it fits: the screenshot goes first, then the oldest log lines."""
        if not bundle:
            return None
        b = dict(bundle)
        for _ in range(12):
            z = gzip.compress(json.dumps(b).encode("utf-8"), 6)
            if len(z) <= BUNDLE_MAX:
                return base64.b64encode(z).decode("ascii")
            if "screenshot_jpg_b64" in b:
                b.pop("screenshot_jpg_b64")
                b["screenshot_dropped"] = "too big"
                continue
            logs = b.get("logs")
            if isinstance(logs, dict) and logs:
                for k, v in list(logs.items()):
                    if isinstance(v, str):
                        logs[k] = v[len(v) // 2:]
                continue
            break
        return None

    def send_report(self, msg):
        st, a = self.post("/v1/report", msg)
        log.info("report %s: server %s, %s%s", str(msg.get("id", "?"))[:8], st or "unreachable", a.get("status") or a.get("error"),
                 " #%s" % a["issue"] if a.get("issue") else "")
        if st == 200 and a.get("ok"):
            return "sent", a
        if st == 429:
            return "limited", a          # (a few reports a day: kept, sent on a later day)
        if st == 0 or st >= 500:
            return "later", a
        return "refused", a

    def report(self, req):
        rep = req.get("report")
        if isinstance(rep, dict) and rep.get("category") == "bridge":
            try:
                msg = self.build_bridge_report(rep, req.get("screenshot"))
            except ValueError as e:
                return {"ok": False, "error": str(e)}
            with self.lock:
                how, a = self.send_bridge_report(msg)
                if how == "sent":
                    return {
                        "ok": True,
                        "status": a.get("status") or "issue",
                        "issue": a.get("issue") or a.get("issueNumber"),
                        "issueUrl": a.get("issueUrl"),
                    }
                if how in ("later", "limited"):
                    self._keep("bridge_report", rep["id"], msg)
                    return {"ok": True, "status": "queued", "why": a.get("error")}
            return {"ok": False, "error": a.get("error") or "the bridge collector refused the report"}
        msg = self.build_report(rep, req.get("screenshot"))
        with self.lock:
            how, a = self.send_report(msg)
            if how == "sent":
                return {"ok": True, "status": a.get("status"), "issue": a.get("issue")}
            if how in ("later", "limited"):
                self._keep("report", msg["id"], msg)
                return {"ok": True, "status": "queued", "why": a.get("error")}
        return {"ok": False, "error": a.get("error") or "the server refused the report"}

    # ---- stats

    def stats(self, req):
        events = req.get("events")
        if not isinstance(events, list) or not events or len(events) > STATS_MAX:
            return {"ok": False, "error": "stats: 1 to %d events" % STATS_MAX}
        events = clean_tree(events)
        st, a = self.post("/v1/events", {"app": "traffic", "events": events})
        log.info("stats: %d event(s) (%s), server %s", len(events),
                 ", ".join(sorted({str(e.get("event")) for e in events if isinstance(e, dict)})), st or "unreachable")
        if st in (200, 204):
            return {"ok": True}
        if st == 0 or st >= 500:
            with self.lock:
                self._keep("stats", secrets.token_hex(4), events)
            return {"ok": True, "queued": True}
        return {"ok": False, "status": st, "error": a.get("error")}

    # ---- the queue

    def flush_queue(self):
        sent = 0
        with self.lock:
            for name in self.queued():
                p = os.path.join(self.qdir, name)
                try:
                    with open(p, encoding="utf-8") as f:
                        q = json.load(f)
                except (OSError, ValueError):
                    self._drop(name)
                    continue
                if q.get("kind") == "bridge_report":
                    how, _ = self.send_bridge_report(q["item"])
                elif q.get("kind") == "report":
                    how, _ = self.send_report(q["item"])
                else:
                    st, _ = self.post("/v1/events", {"app": "traffic", "events": q["item"]})
                    how = "sent" if st in (200, 204) else ("later" if st == 0 or st >= 500 else "refused")
                if how == "sent":
                    sent += 1
                    self._drop(name)
                elif how == "refused" or (how == "later" and q.get("tries", 0) + 1 >= MAX_TRIES):
                    self._drop(name)
                elif how == "limited":
                    break                        # (today's reports are used up: the rest waits for a later round)
                else:
                    q["tries"] = q.get("tries", 0) + 1
                    with open(p, "w", encoding="utf-8") as f:
                        json.dump(q, f)
                    break                        # (the server cannot be reached: the rest waits for the next round)
        return sent

    # ---- requests

    def hello(self, _req):
        return {"ok": True, "version": VERSION, "server": self.server or None, "queued": len(self.queued()),
                "tester": self.tester()}

    OPS = ("hello", "report", "stats")

    def handle(self, req):
        op = req.get("op") if isinstance(req, dict) else None
        if op not in self.OPS:
            return {"ok": False, "error": "unknown op %r" % (op,)}
        try:
            return getattr(self, op)(req)
        except Exception as e:      # (one bad request never stops the helper)
            log.exception("op %s failed", op)
            return {"ok": False, "error": "helper error: %s" % e}


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        helper = self.server.helper
        wlock = threading.Lock()

        def answer(req):
            out = helper.handle(req)
            out["id"] = req.get("id") if isinstance(req, dict) else None
            line = (json.dumps(out) + "\n").encode("utf-8")
            with wlock:
                try:
                    self.wfile.write(line)
                    self.wfile.flush()
                except (OSError, ValueError):
                    pass

        while True:
            try:
                line = self.rfile.readline(LINE_MAX + 1)
            except (ConnectionError, OSError):
                return                   # (the game closed its side: normal when a level unloads or the game quits)
            if not line:
                return
            if len(line) > LINE_MAX:
                answer({"op": None})
                return
            try:
                req = json.loads(line.decode("utf-8"))
            except ValueError:
                continue
            threading.Thread(target=answer, args=(req,), daemon=True).start()


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = os.name != "nt"


def serve(helper, port):
    srv = Server(("127.0.0.1", port), Handler)
    srv.helper = helper

    def retry():
        while True:
            time.sleep(RETRY_S)
            if helper.queued():
                n = helper.flush_queue()
                if n:
                    log.info("sent %d queued item(s)", n)
    threading.Thread(target=retry, daemon=True).start()
    return srv


def main(argv=None):
    ap = argparse.ArgumentParser(description="Earth Traffic helper, beside the game")
    ap.add_argument("--port", type=int, default=DEFAULT_PORT)
    ap.add_argument("--server", default=DEFAULT_SERVER)
    ap.add_argument("--data", default=os.path.join(os.path.expanduser("~"), ".earth_traffic_helper"))
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    helper = Helper(a.server, a.data)
    srv = serve(helper, a.port)
    log.info("Earth Traffic helper %s on 127.0.0.1:%d, server %s, %d queued%s", VERSION, a.port,
             helper.server or "(none)", len(helper.queued()), ", TESTER (sends are marked as tests)" if helper.tester() else "")
    if helper.queued():
        threading.Thread(target=helper.flush_queue, daemon=True).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
