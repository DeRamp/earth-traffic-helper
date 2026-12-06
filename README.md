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

**Test PCs:** make an empty file named `tester` in the helper's data folder (`%USERPROFILE%\.earth_traffic_helper\tester`
on Windows; or set `EARTH_TRAFFIC_TESTER=1`). Everything that PC sends is then marked as a test: the stats page shows
it under **My tests**, not with players, and its reports open as `[Test]` issues labelled `from-agent`. No restart
needed. Every user folder on that PC (C:\BeamNGTest too) goes through the same helper, so one file covers them all.

The source lives in the Earth Traffic repository, `helper/earth_traffic_helper.py`. This repository holds this README,
`beamngEarth_addon.json` and the licence. Each release has exactly one asset, `earth_traffic_helper.py`. Releases are
full releases, not pre-releases: BeamNG.Earth's Add-ons page installs only the newest full release.

**Releasing:** copy `helper/earth_traffic_helper.py` from Earth Traffic here with a new `VERSION`, add
`release-notes/<VERSION>.md`, and merge to main. `.github/workflows/release.yml` then publishes `v<VERSION>` as a full
release with the file as its one asset. It does nothing when that version is already released.
