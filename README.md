# Earth Traffic helper

The helper that sends [Earth Traffic](https://github.com/DeRamp/beamng-earth-traffic)'s bug reports, and stats if
you allow them. BeamNG.drive's mods cannot reach the internet, so the mod talks to this program on your PC, and it
talks to the server over HTTPS.

**One Python file, standard library only. Runs beside the game through BeamNG.Earth's Add-ons page.**

## Install

The mod offers it in the ESC menu's **Traffic** tab: press **Install**. Or by hand:

1. In BeamNG.Earth, open **Add-ons** > **Add from GitHub**, paste `DeRamp/earth-traffic-helper` and press **Install**.
2. Press **Start**, and tick **Start with BeamNG.Earth**.

## What it sends

Only what the game hands it: your bug reports when you press Send, and stats if you said Yes. Full list:
[Earth Traffic privacy](https://github.com/DeRamp/beamng-earth-traffic/blob/main/docs/PRIVACY.md).

## Running it by hand

```
python earth_traffic_helper.py [--port 47821] [--server URL] [--data DIR]
```

## For the maintainer

The source lives in the Earth Traffic repository, `helper/earth_traffic_helper.py`. This repository holds this README,
`beamngEarth_addon.json` and the licence. Each release has exactly one asset, `earth_traffic_helper.py`. Releases are
full releases, not pre-releases: BeamNG.Earth's Add-ons page installs only the newest full release.
