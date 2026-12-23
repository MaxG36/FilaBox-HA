"""FilaBox Sync – gleicht Bambu-AMS-Slots (ha-bambulab) mit Spoolman ab.

- Spule mit bekanntem RFID-Tag im Slot  -> Ort = Slot, Restmenge vom AMS übernehmen
- Spule verschwindet aus dem Slot       -> aus dem Slot austragen, Push mit "Zurück in Box …"
- Unbekannte Bambu-Spule im Slot        -> Push "mit FilaBox einlagern"
- Slots ohne Tag (Fremdfilament) und ein ausgeschalteter Drucker werden ignoriert.
"""
import asyncio
import json
import logging
import os
import re
from datetime import datetime, timezone

import aiohttp
import aiohttp.web

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("filabox")

OPTIONS = json.load(open("/data/options.json"))
SPOOLMAN = OPTIONS["spoolman_url"].rstrip("/") + "/api/v1"
NOTIFY = (OPTIONS.get("notify_service") or "").strip().removeprefix("notify.")
DELAY = int(OPTIONS.get("removal_delay_seconds", 60))
ONLINE_ENTITY = OPTIONS.get("printer_online_entity") or "binary_sensor.3d_drucker_bambulab_h2d_online"
SLOTS = {s["entity"]: s["name"] for s in OPTIONS["slots"]}
USAGE_FILE = "/data/usage.jsonl"
DEVICES_FILE = "/data/devices.json"


def _fcm_account():
    raw = (OPTIONS.get("fcm_service_account") or "").strip()
    if not raw:
        return None
    try:
        acc = json.loads(raw)
        return acc if acc.get("private_key") and acc.get("client_email") and acc.get("project_id") else None
    except Exception as e:
        log.warning("fcm_service_account ist kein gültiges JSON: %s", e)
        return None


FCM = _fcm_account()


class FcmSender:
    """Firebase Cloud Messaging (HTTP v1) mit Service-Account – Push direkt an die FilaBox-App."""

    def __init__(self, session, account):
        self.s = session
        self.acc = account
        self.token = None
        self.expires = 0

    async def access_token(self):
        import base64, time
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding
        if self.token and time.time() < self.expires - 60:
            return self.token
        now = int(time.time())
        b64 = lambda d: base64.urlsafe_b64encode(d).rstrip(b"=")
        header = b64(json.dumps({"alg": "RS256", "typ": "JWT"}).encode())
        claims = b64(json.dumps({
            "iss": self.acc["client_email"], "scope": "https://www.googleapis.com/auth/firebase.messaging",
            "aud": "https://oauth2.googleapis.com/token", "iat": now, "exp": now + 3600,
        }).encode())
        key = serialization.load_pem_private_key(self.acc["private_key"].encode(), password=None)
        sig = b64(key.sign(header + b"." + claims, padding.PKCS1v15(), hashes.SHA256()))
        jwt = (header + b"." + claims + b"." + sig).decode()
        async with self.s.post("https://oauth2.googleapis.com/token", data={
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": jwt,
        }) as r:
            d = await r.json()
            if "access_token" not in d:
                raise RuntimeError(f"Google-Anmeldung fehlgeschlagen: {d}")
            self.token = d["access_token"]
            self.expires = now + int(d.get("expires_in", 3600))
            return self.token

    async def send(self, device_token, data):
        url = f"https://fcm.googleapis.com/v1/projects/{self.acc['project_id']}/messages:send"
        msg = {"message": {"token": device_token, "data": {k: str(v) for k, v in data.items()},
                           "android": {"priority": "high"}}}
        async with self.s.post(url, json=msg, headers={"Authorization": f"Bearer {await self.access_token()}"}) as r:
            if r.status == 404 or r.status == 400 and "UNREGISTERED" in await r.text():
                return "gone"
            if r.status >= 300:
                log.warning("FCM-Versand fehlgeschlagen: %s %s", r.status, await r.text())
                return "error"
            return "ok"


def load_devices():
    try:
        return json.load(open(DEVICES_FILE))
    except Exception:
        return {}


def save_devices(d):
    json.dump(d, open(DEVICES_FILE, "w"))


def _ams_units():
    """AMS-Einheiten aus den Slot-Entitäten ableiten:
    sensor.<geraet>_ams_2_pro_slot_1 -> Basis <geraet>_ams_2_pro, Slots mit Namens-Präfix "AMS 2 Pro"."""
    units = {}
    for ent, name in SLOTS.items():
        m = re.match(r"sensor\.(.+)_slot_\d+$", ent)
        if not m:
            continue
        u = units.setdefault(m.group(1), {"slots": []})
        u["slots"].append(name)
    return units


AMS_UNITS = _ams_units()
def _token():
    t = os.environ.get("SUPERVISOR_TOKEN")
    if t:
        return t
    try:
        return open("/run/s6/container_environment/SUPERVISOR_TOKEN").read().strip()
    except Exception:
        raise SystemExit("SUPERVISOR_TOKEN fehlt")


TOKEN = _token()
HA_REST = "http://supervisor/core/api"
HA_WS = "ws://supervisor/core/websocket"
STATE_FILE = "/data/state.json"

ACTION_BACK = "FILABOX_BACK_"
ACTION_OPEN = "FILABOX_OPEN"


def load_state():
    try:
        return json.load(open(STATE_FILE))
    except Exception:
        return {"notified_unknown": []}


def save_state(st):
    json.dump(st, open(STATE_FILE, "w"))


def dec(extra, key):
    raw = (extra or {}).get(key)
    if not raw:
        return None
    try:
        v = json.loads(raw)
        return v or None
    except Exception:
        return raw


def enc(v):
    return json.dumps(v)


def tag_of(attrs):
    t = (attrs.get("tag_uid") or "").upper()
    if not t or set(t) <= {"0"}:
        return None
    return t[:8]


def same_tag(a, b):
    if not a or not b:
        return False
    n = min(len(a), len(b))
    return n >= 8 and a.upper()[:n] == b.upper()[:n]


class Sync:
    def __init__(self, session):
        self.s = session
        self.state = load_state()
        self.lock = asyncio.Lock()
        self.connected = False
        self.fcm = FcmSender(session, FCM) if FCM else None
        log.info("Push direkt an FilaBox: %s", "aktiv" if self.fcm else "aus (Benachrichtigung über Home Assistant)")

    # ---------- Spoolman ----------
    async def sm(self, method, path, body=None):
        async with self.s.request(method, SPOOLMAN + path, json=body, timeout=aiohttp.ClientTimeout(total=15)) as r:
            if r.status >= 300:
                raise RuntimeError(f"Spoolman {r.status}: {await r.text()}")
            return await r.json()

    async def spools(self):
        return await self.sm("GET", "/spool?allow_archived=false")

    def find_by_tag(self, spools, tag, uuid):
        for sp in spools:
            ex = sp.get("extra", {})
            if same_tag(dec(ex, "tag_uid_1"), tag) or same_tag(dec(ex, "tag_uid_2"), tag):
                return sp
            if uuid and dec(ex, "tray_uuid") == uuid:
                return sp
        return None

    # ---------- Home Assistant ----------
    async def ha_get(self, path):
        async with self.s.get(HA_REST + path, headers={"Authorization": f"Bearer {TOKEN}"}) as r:
            return await r.json()

    # ---------- Status für die App ----------
    async def status_handler(self, request):
        online = None
        slots = []
        try:
            st = await self.ha_get(f"/states/{ONLINE_ENTITY}")
            online = st.get("state") == "on"
            for entity, name in SLOTS.items():
                s = await self.ha_get(f"/states/{entity}")
                a = s.get("attributes", {})
                slots.append({
                    "name": name,
                    "state": s.get("state"),
                    "filament": a.get("name"),
                    "color": a.get("color"),
                    "tag": tag_of(a),
                })
        except Exception as e:
            log.warning("Status: %s", e)
        return aiohttp.web.json_response({
            "sync": "ok",
            "ha_connected": self.connected,
            "printer_online": online,
            "slots": slots,
        })

    # ---------- Box-Codes (Code -> Lagerort) ----------
    BOXES_FILE = "/data/boxes.json"

    def load_boxes(self):
        try:
            return json.load(open(self.BOXES_FILE))
        except Exception:
            return {"codes": {}, "next_id": 1}

    def save_boxes(self, data):
        json.dump(data, open(self.BOXES_FILE, "w"))

    async def boxes_get(self, request):
        return aiohttp.web.json_response(self.load_boxes())

    async def boxes_post(self, request):
        """{"set": {code: location}} | {"rename": {"from": a, "to": b}} | {"allocate": true}"""
        body = await request.json()
        data = self.load_boxes()
        if "set" in body:
            for code, loc in body["set"].items():
                if loc:
                    data["codes"][code] = loc
                else:
                    data["codes"].pop(code, None)
        if "rename" in body:
            a, b = body["rename"]["from"], body["rename"]["to"]
            for code, loc in list(data["codes"].items()):
                if loc == a:
                    data["codes"][code] = b
            data["codes"]["loc:" + a] = b
            for k, v in list(data["codes"].items()):
                if k.startswith("loc:") and v == a:
                    data["codes"][k] = b
        if body.get("allocate"):
            data["allocated"] = data.get("next_id", 1)
            data["next_id"] = data["allocated"] + 1
        self.save_boxes(data)
        return aiohttp.web.json_response(data)

    async def start_status_server(self):
        app = aiohttp.web.Application()
        app.router.add_get("/status", self.status_handler)
        app.router.add_get("/boxes", self.boxes_get)
        app.router.add_post("/boxes", self.boxes_post)
        app.router.add_get("/usage", self.usage_get)
        app.router.add_post("/devices", self.devices_post)
        app.router.add_post("/action", self.action_post)
        app.router.add_post("/push/test", self.push_test)
        runner = aiohttp.web.AppRunner(app)
        await runner.setup()
        await aiohttp.web.TCPSite(runner, "0.0.0.0", 7913).start()
        log.info("Status-Server auf Port 7913")

    async def push(self, data):
        """An alle registrierten FilaBox-Geräte senden. True, wenn mindestens eines erreicht wurde."""
        if not self.fcm:
            return False
        devices = load_devices()
        if not devices:
            return False
        ok = False
        for tok in list(devices):
            try:
                res = await self.fcm.send(tok, data)
            except Exception as e:
                log.warning("FCM: %s", e)
                continue
            if res == "gone":
                devices.pop(tok, None)
                save_devices(devices)
                log.info("Abgemeldetes Gerät entfernt")
            ok = ok or res == "ok"
        return ok

    async def notify(self, title, message, actions=None, tag=None):
        if await self.push({"type": "notify", "title": title, "body": message, "tag": tag or "",
                            "actions": json.dumps(actions or [])}):
            return
        if not NOTIFY:
            log.info("Keine Benachrichtigung (notify_service leer): %s – %s", title, message)
            return
        data = {"title": title, "message": message, "data": {"group": "filabox"}}
        if actions:
            data["data"]["actions"] = actions
        if tag:
            data["data"]["tag"] = tag
        try:
            async with self.s.post(
                f"{HA_REST}/services/notify/{NOTIFY}", json=data,
                headers={"Authorization": f"Bearer {TOKEN}"},
            ) as r:
                if r.status >= 300:
                    log.warning("Notify fehlgeschlagen: %s %s", r.status, await r.text())
        except Exception as e:
            log.warning("Notify fehlgeschlagen: %s", e)

    async def clear_notification(self, tag):
        if await self.push({"type": "clear", "tag": tag}):
            return
        if not NOTIFY:
            return
        try:
            async with self.s.post(
                f"{HA_REST}/services/notify/{NOTIFY}",
                json={"message": "clear_notification", "data": {"tag": tag}},
                headers={"Authorization": f"Bearer {TOKEN}"},
            ):
                pass
        except Exception as e:
            log.warning("Nachricht entfernen fehlgeschlagen: %s", e)

    # ---------- Kernlogik ----------
    async def handle_slot(self, entity, state_obj):
        if state_obj is None:
            return
        st = state_obj.get("state")
        if st in ("unavailable", "unknown", None):
            return  # Drucker aus/offline -> nichts anfassen
        attrs = state_obj.get("attributes", {})
        slot = SLOTS[entity]
        tag = tag_of(attrs)
        uuid = attrs.get("tray_uuid")
        if uuid and set(uuid) <= {"0"}:
            uuid = None

        async with self.lock:
            spools = await self.spools()
            current = self.find_by_tag(spools, tag, uuid) if tag else None

            # Spulen, die noch in diesem Slot gebucht sind, aber nicht mehr drin stecken
            for sp in spools:
                if sp.get("location") == slot and (current is None or sp["id"] != current["id"]):
                    await self.removed(sp, slot)

            if tag is None:
                return  # leer oder Fremdfilament ohne Tag

            if current is None:
                current = await self.link_untagged(spools, attrs, tag, uuid, slot)
            if current is None:
                if tag not in self.state["notified_unknown"]:
                    self.state["notified_unknown"].append(tag)
                    save_state(self.state)
                    await self.notify(
                        "Unbekannte Bambu-Spule",
                        f"{attrs.get('name', 'Spule')} in {slot} ist noch nicht in FilaBox. "
                        "Spule mit „Neue Spule“ einlagern.",
                        actions=[{"action": ACTION_OPEN, "title": "FilaBox öffnen", "uri": "app://de.maxg36.filabox"}],
                        tag=f"filabox-unknown-{tag}",
                    )
                return

            await self.inserted(current, slot, attrs, uuid)

    async def link_untagged(self, spools, attrs, tag, uuid, slot):
        """Spule ohne Tags (per Karton eingelagert) mit dem ersten AMS-Kontakt verknüpfen."""
        fid = (attrs.get("filament_id") or "").upper()
        color = (attrs.get("color") or "").lstrip("#")[:6].upper()
        if not fid:
            return None
        cands = [
            sp for sp in spools
            if not dec(sp.get("extra"), "tag_uid_1")
            and not (sp.get("location") or "").startswith("AMS")
            and (dec(sp["filament"].get("extra"), "bambu_filament_id") or "").upper() == fid
            and (sp["filament"].get("color_hex") or "").upper() == color
        ]
        if not cands:
            return None
        cands.sort(key=lambda sp: (sp.get("first_used") is not None, sp["id"]))  # ungeöffnete zuerst
        sp = cands[0]
        extra = {"tag_uid_1": enc(tag)}
        if uuid:
            extra["tray_uuid"] = enc(uuid)
        await self.sm("PATCH", f"/spool/{sp['id']}", {"extra": extra})
        log.info("#%s %s mit Tag %s verknüpft (%s)", sp["id"], sp["filament"]["name"], tag, slot)
        await self.notify(
            "Spule verknüpft",
            f"{sp['filament']['name']} wurde im {slot} erkannt und mit dem Tag verknüpft. "
            "Den zweiten Tag kannst du später in FilaBox nachscannen.",
            tag=f"filabox-link-{sp['id']}",
        )
        return await self.sm("GET", f"/spool/{sp['id']}")

    async def inserted(self, sp, slot, attrs, uuid):
        patch = {}
        extra = {}
        loc = sp.get("location")
        if loc != slot:
            if loc and not loc.startswith("AMS"):
                extra["last_box"] = enc(loc)
            patch["location"] = slot
            log.info("#%s %s -> %s", sp["id"], sp["filament"]["name"], slot)
            await self.clear_notification(f"filabox-spool-{sp['id']}")
        if uuid and not dec(sp.get("extra"), "tray_uuid"):
            extra["tray_uuid"] = enc(uuid)
        rem = attrs.get("remaining_weight_g")
        pending = dec(sp.get("extra"), "ams_pending") == "1"
        if attrs.get("remain_enabled") and isinstance(rem, (int, float)) and rem >= 0:
            if pending or abs((sp.get("remaining_weight") or 0) - rem) >= 1:
                patch["remaining_weight"] = rem
                old = sp.get("remaining_weight")
                if not pending and loc == slot and old is not None and 0 < old - rem < 1000:
                    self.log_usage(sp, old - rem)
            if pending:
                extra["ams_pending"] = enc("")
                log.info("#%s Restmenge vom AMS übernommen: %s g", sp["id"], rem)
        if not sp.get("first_used"):
            patch["first_used"] = datetime.now(timezone.utc).isoformat()
        if extra:
            patch["extra"] = extra
        if patch:
            await self.sm("PATCH", f"/spool/{sp['id']}", patch)

    async def removed(self, sp, slot):
        await self.sm("PATCH", f"/spool/{sp['id']}", {"location": ""})
        log.info("#%s %s aus %s entnommen", sp["id"], sp["filament"]["name"], slot)
        asyncio.create_task(self.removed_notify(sp["id"], slot))

    async def removed_notify(self, sid, slot):
        # Kurz warten: nur umgesteckt (anderer Slot)? Dann keine Nachricht.
        await asyncio.sleep(DELAY)
        try:
            sp = await self.sm("GET", f"/spool/{sid}")
        except Exception as e:
            log.warning("Spule #%s: %s", sid, e)
            return
        if sp.get("location"):
            return
        name = sp["filament"]["name"]
        last_box = dec(sp.get("extra"), "last_box")
        rest = sp.get("remaining_weight")
        rest_txt = f" (~{int(rest)} g übrig)" if rest is not None else ""
        actions = []
        if last_box:
            actions.append({"action": f"{ACTION_BACK}{sid}", "title": f"Zurück in {last_box}"})
        actions.append({"action": ACTION_OPEN, "title": "Andere Box" if last_box else "In Box einlagern",
                        "uri": f"filabox://store/{sid}"})
        await self.notify(
            f"{name} entnommen",
            f"Aus {slot}{rest_txt}. In welche Box kommt die Spule?",
            actions=actions, tag=f"filabox-spool-{sid}",
        )

    async def notification_action(self, action):
        if not action.startswith(ACTION_BACK):
            return
        sid = int(action[len(ACTION_BACK):])
        async with self.lock:
            sp = await self.sm("GET", f"/spool/{sid}")
            box = dec(sp.get("extra"), "last_box")
            if box and not (sp.get("location") or "").startswith("AMS"):
                await self.sm("PATCH", f"/spool/{sid}", {"location": box})
                log.info("#%s zurück in %s", sid, box)

    # ---------- Push-Geräte ----------
    async def devices_post(self, request):
        body = await request.json()
        tok = (body.get("token") or "").strip()
        if not tok:
            return aiohttp.web.json_response({"error": "token fehlt"}, status=400)
        d = load_devices()
        d[tok] = {"name": body.get("name") or "", "seen": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        save_devices(d)
        return aiohttp.web.json_response({"ok": True, "fcm": bool(self.fcm), "devices": len(d)})

    async def action_post(self, request):
        body = await request.json()
        await self.notification_action(body.get("action", ""))
        return aiohttp.web.json_response({"ok": True})

    async def push_test(self, request):
        if not self.fcm:
            return aiohttp.web.json_response({"ok": False, "error": "FCM ist in FilaBox Sync nicht eingerichtet"})
        ok = await self.push({"type": "notify", "title": "FilaBox", "body": "Test: Benachrichtigungen kommen direkt in FilaBox an.",
                              "tag": "filabox-test", "actions": "[]"})
        return aiohttp.web.json_response({"ok": ok, "error": None if ok else "Kein Gerät erreicht"})

    # ---------- Verbrauch ----------
    def log_usage(self, sp, grams):
        f = sp.get("filament", {})
        rec = {
            "t": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "spool": sp["id"], "filament": f.get("id"), "name": f.get("name"),
            "material": f.get("material"), "color": f.get("color_hex"),
            "price": sp.get("price") if sp.get("price") is not None else f.get("price"),
            "weight": sp.get("initial_weight") or f.get("weight") or 1000, "g": round(grams, 1),
            "list_price": f.get("price"), "list_weight": f.get("weight") or 1000,
        }
        with open(USAGE_FILE, "a") as fh:
            fh.write(json.dumps(rec) + "\n")

    async def usage_get(self, request):
        try:
            rows = [json.loads(l) for l in open(USAGE_FILE) if l.strip()]
        except FileNotFoundError:
            rows = []
        return aiohttp.web.json_response(rows)

    # ---------- Trocknung ----------
    async def handle_drying(self, base, new_state):
        """AMS-Trocknung beobachten; nach einem vollständigen Lauf die Spulen darin als getrocknet eintragen."""
        st = (new_state or {}).get("state")
        runs = self.state.setdefault("drying", {})
        if st == "on":
            if base not in runs:
                dur = None
                for key in ("trocknungsdauer", "drying_duration"):
                    try:
                        v = (await self.ha_get(f"/states/sensor.{base}_{key}")).get("state")
                        dur = float(v)
                        break
                    except Exception:
                        pass
                runs[base] = {"start": new_state.get("last_changed") or datetime.now(timezone.utc).isoformat(), "hours": dur}
                save_state(self.state)
                log.info("Trocknung gestartet: %s (%s h)", base, dur)
            return
        if st != "off" or base not in runs:
            return  # unavailable/unknown: Lauf offen lassen
        run = runs.pop(base)
        save_state(self.state)
        start = datetime.fromisoformat(run["start"].replace("Z", "+00:00"))
        hours = (datetime.now(timezone.utc) - start).total_seconds() / 3600
        need = 0.9 * run["hours"] if run.get("hours") else 2.0
        if hours < max(need, 0.5):
            log.info("Trocknung %s nach %.1f h abgebrochen – nicht eingetragen", base, hours)
            return
        today = datetime.now().date().isoformat()
        slots = AMS_UNITS.get(base, {}).get("slots", [])
        async with self.lock:
            for sp in await self.spools():
                if sp.get("location") in slots:
                    await self.sm("PATCH", f"/spool/{sp['id']}", {"extra": {"last_dried": enc(today)}})
                    log.info("#%s %s als getrocknet eingetragen (%s, %.1f h)", sp["id"], sp["filament"]["name"], base, hours)

    def drying_entity(self, eid):
        for base in AMS_UNITS:
            if eid in (f"binary_sensor.{base}_trocknen", f"binary_sensor.{base}_drying"):
                return base
        return None

    # ---------- Nachschub ----------
    STOCK_LIMIT = 500

    async def check_stock(self):
        filaments = await self.sm("GET", "/filament")
        spools = await self.sm("GET", "/spool?allow_archived=false")
        notified = set(self.state.get("stock_low", []))
        low_now = {}
        for f in filaments:
            if dec(f.get("extra"), "watch_stock") != "1":
                continue
            mine = [sp for sp in spools if sp.get("filament", {}).get("id") == f["id"]]
            name = f.get("name") or f"Filament #{f['id']}"
            if not mine:
                low_now[str(f["id"])] = (name, "Aufgebraucht – keine Spule mehr auf Lager.")
            elif len(mine) == 1:
                rest = mine[0].get("remaining_weight")
                if rest is not None and rest < self.STOCK_LIMIT and dec(mine[0].get("extra"), "ams_pending") != "1":
                    low_now[str(f["id"])] = (name, f"Letzte Spule nur noch ~{int(rest)} g.")
        for fid, (name, text) in low_now.items():
            if fid not in notified:
                await self.notify(f"Nachkaufen: {name}", text,
                                  actions=[{"action": ACTION_OPEN, "title": "FilaBox öffnen", "uri": "app://de.maxg36.filabox"}],
                                  tag=f"filabox-stock-{fid}")
                log.info("Nachschub-Warnung: %s – %s", name, text)
        for fid in notified - set(low_now):
            await self.clear_notification(f"filabox-stock-{fid}")
        self.state["stock_low"] = sorted(low_now)
        save_state(self.state)

    async def stock_loop(self):
        await asyncio.sleep(30)
        while True:
            try:
                await self.check_stock()
            except Exception as e:
                log.warning("Bestandsprüfung: %s", e)
            await asyncio.sleep(300)

    # ---------- Ablauf ----------
    async def full_sync(self):
        for entity in SLOTS:
            try:
                await self.handle_slot(entity, await self.ha_get(f"/states/{entity}"))
            except Exception as e:
                log.warning("Sync %s: %s", entity, e)

    async def run(self):
        while True:
            try:
                async with self.s.ws_connect(HA_WS, heartbeat=30) as ws:
                    await ws.receive_json()
                    await ws.send_json({"type": "auth", "access_token": TOKEN})
                    if (await ws.receive_json()).get("type") != "auth_ok":
                        raise RuntimeError("HA-Anmeldung fehlgeschlagen")
                    await ws.send_json({"id": 1, "type": "subscribe_events", "event_type": "state_changed"})
                    await ws.send_json({"id": 2, "type": "subscribe_events", "event_type": "mobile_app_notification_action"})
                    self.connected = True
                    log.info("Verbunden, beobachte %d Slots", len(SLOTS))
                    if not NOTIFY:
                        log.warning("notify_service ist leer – es werden keine Push-Nachrichten gesendet. "
                                    "Handynamen in der Konfiguration eintragen, z. B. mobile_app_<handy>.")
                    await self.full_sync()
                    for base in AMS_UNITS:
                        for suffix in ("trocknen", "drying"):
                            try:
                                stt = await self.ha_get(f"/states/binary_sensor.{base}_{suffix}")
                                if stt.get("state") == "on":
                                    await self.handle_drying(base, stt)
                                break
                            except Exception:
                                pass
                    async for msg in ws:
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            continue
                        data = json.loads(msg.data)
                        if data.get("type") != "event":
                            continue
                        ev = data["event"]
                        try:
                            if ev["event_type"] == "state_changed":
                                eid = ev["data"]["entity_id"]
                                if eid in SLOTS:
                                    await self.handle_slot(eid, ev["data"].get("new_state"))
                                elif eid.startswith("binary_sensor.") and (base := self.drying_entity(eid)):
                                    await self.handle_drying(base, ev["data"].get("new_state"))
                            elif ev["event_type"] == "mobile_app_notification_action":
                                await self.notification_action(ev["data"].get("action", ""))
                        except Exception as e:
                            log.warning("Fehler bei Ereignis: %s", e)
            except Exception as e:
                log.warning("Verbindung verloren: %s – neuer Versuch in 10 s", e)
            self.connected = False
            await asyncio.sleep(10)


async def main():
    async with aiohttp.ClientSession() as session:
        sync = Sync(session)
        await sync.start_status_server()
        asyncio.create_task(sync.stock_loop())
        await sync.run()


asyncio.run(main())
