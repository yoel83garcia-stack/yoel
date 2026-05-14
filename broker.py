"""
broker.py — Sesión broker con reconexión automática, pares reales, resultados rápidos
- Digital y Binary en pares reales (forex sin -OTC)
- Resultados en tiempo real via callbacks y websocket
- Reconexión automática cada 30s
"""
import logging
import threading
import time
from typing import Optional, Callable
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

HEARTBEAT_INTERVAL = 30
MAX_RECONNECT_TRIES = 10
RECONNECT_BASE_WAIT = 5

# Mapa de nombres exactos que IQ Option registra para índices en binary.
INDEX_BINARY_VARIANTS: dict[str, list[str]] = {
    # Eurostoxx 50
    "EU50":        ["EU50-OTC", "EU50/USD-OTC", "EU50", "EU50/USD"],
    # S&P 500
    "SP500":       ["SP500-OTC", "SP500/USD-OTC", "SP500", "SP500/USD"],
    "US500":       ["SP500-OTC", "US500-OTC", "SP500/USD-OTC", "US500/USD-OTC"],
    # Dow Jones 30
    "US30":        ["US30-OTC", "US30/USD-OTC", "US30", "US30/USD"],
    # Nasdaq 100
    "USNDAQ100":   ["USNDAQ100-OTC", "USNDAQ100/USD-OTC", "USNDAQ100"],
    "US100":       ["USNDAQ100-OTC", "US100-OTC", "US100/USD-OTC", "US100"],
    # Russell 2000
    "US2000":      ["US2000-OTC", "US2000/USD-OTC", "US2000"],
    # UK FTSE 100
    "UK100":       ["UK100-OTC", "UK100/USD-OTC", "UK100"],
    # Nikkei 225
    "JP225":       ["JP225-OTC", "JP225/USD-OTC", "JP225"],
    # ASX 200
    "AUS200":      ["AUS200-OTC", "AUS200/USD-OTC", "AUS200"],
    # CAC 40
    "FR40":        ["FR40-OTC", "FR40/USD-OTC", "FR40"],
    # DAX / GER30
    "GER30":       ["GER30-OTC", "GER30/USD-OTC", "GER30"],
    # Hang Seng
    "HK33":        ["HK33-OTC", "HK33/USD-OTC", "HK33"],
    "HK50":        ["HK33-OTC", "HK50-OTC", "HK33/USD-OTC"],
    # Combos
    "GER30UK100":  ["GER30/UK100-OTC", "GER30UK100-OTC"],
    "US30JP225":   ["US30/JP225-OTC",  "US30JP225-OTC"],
    "US100JP225":  ["US100/JP225-OTC", "US100JP225-OTC"],
    # SP35
    "SP35":        ["SP35-OTC", "SP35/USD-OTC", "SP35"],
    # EU50 alternativo
    "EU50USD":     ["EU50-OTC", "EU50/USD-OTC"],
    # Magnificent 7
    "MAGNIFICENT7": ["MAGNIFICENT7-OTC", "MAGNIFICENT7/USD-OTC"],
}

# Forex real - nombres exactos sin -OTC
FOREX_REAL_MAP = {
    "EURUSD": "EURUSD", "GBPUSD": "GBPUSD", "USDJPY": "USDJPY",
    "AUDUSD": "AUDUSD", "USDCAD": "USDCAD", "USDCHF": "USDCHF",
    "NZDUSD": "NZDUSD", "EURGBP": "EURGBP", "EURJPY": "EURJPY",
    "GBPJPY": "GBPJPY", "EURCAD": "EURCAD", "AUDCAD": "AUDCAD",
    "AUDCHF": "AUDCHF", "CADJPY": "CADJPY", "CHFJPY": "CHFJPY",
    "AUDNZD": "AUDNZD", "GBPCAD": "GBPCAD", "GBPCHF": "GBPCHF",
    "GBPAUD": "GBPAUD", "EURAUD": "EURAUD", "EURNZD": "EURNZD",
    "CADCHF": "CADCHF", "NZDJPY": "NZDJPY", "NZDCAD": "NZDCAD",
    "GBPNZD": "GBPNZD", "NZDCHF": "NZDCHF", "AUDJPY": "AUDJPY",
}

# Mapa de activos forex OTC: nombre-op → nombre exacto OTC
FOREX_OTC_MAP = {
    "EURUSD-OTC": "EURUSD-OTC", "GBPUSD-OTC": "GBPUSD-OTC", "USDJPY-OTC": "USDJPY-OTC",
    "AUDUSD-OTC": "AUDUSD-OTC", "USDCAD-OTC": "USDCAD-OTC", "USDCHF-OTC": "USDCHF-OTC",
    "NZDUSD-OTC": "NZDUSD-OTC", "EURGBP-OTC": "EURGBP-OTC", "EURJPY-OTC": "EURJPY-OTC",
    "GBPJPY-OTC": "GBPJPY-OTC", "EURCAD-OTC": "EURCAD-OTC", "AUDCAD-OTC": "AUDCAD-OTC",
    "AUDCHF-OTC": "AUDCHF-OTC", "CADJPY-OTC": "CADJPY-OTC", "CHFJPY-OTC": "CHFJPY-OTC",
    "AUDNZD-OTC": "AUDNZD-OTC", "GBPCAD-OTC": "GBPCAD-OTC", "GBPCHF-OTC": "GBPCHF-OTC",
    "GBPAUD-OTC": "GBPAUD-OTC", "EURAUD-OTC": "EURAUD-OTC", "EURNZD-OTC": "EURNZD-OTC",
    "CADCHF-OTC": "CADCHF-OTC", "NZDJPY-OTC": "NZDJPY-OTC", "NZDCAD-OTC": "NZDCAD-OTC",
    "GBPNZD-OTC": "GBPNZD-OTC", "NZDCHF-OTC": "NZDCHF-OTC", "AUDJPY-OTC": "AUDJPY-OTC",
}


def _make_api(broker_type: str, email: str, password: str):
    if broker_type == "exnova":
        try:
            from exnova.stable_api import IQ_Option as _API
        except ImportError:
            import subprocess, sys
            subprocess.run([sys.executable, "-m", "pip", "install",
                "git+https://github.com/zagmi/exnova.git"], check=True)
            from exnova.stable_api import IQ_Option as _API
    else:
        from iqoptionapi.stable_api import IQ_Option as _API
    return _API(email, password)


def _resolve_forex_real(asset: str) -> str:
    """Resuelve nombre forex real limpio sin -OTC."""
    au = asset.upper().replace("-OTC", "").replace("-OP", "").strip()
    return FOREX_REAL_MAP.get(au, au)


class BrokerSession:
    def __init__(self, group_config: dict):
        self.group_id     = group_config["id"]
        self.broker_type  = group_config.get("broker", "iqoption")
        self.email        = group_config["email"]
        self.password     = group_config["password"]
        self.account_type = group_config.get("account_type", "PRACTICE")
        self._api         = None
        self._lock        = threading.Lock()
        self._connected   = False
        self._reconnecting = False
        self._hb_thread   = None
        self._hb_running  = False
        self.on_reconnect = None
        
        # 🔥 Callbacks para resultados en tiempo real
        self._result_callbacks: dict[int, Callable] = {}
        self._result_lock = threading.Lock()
        self._poller_thread = None
        self._poller_running = False

    def connect(self) -> bool:
        with self._lock:
            return self._do_connect()

    def _do_connect(self) -> bool:
        try:
            self._api = _make_api(self.broker_type, self.email, self.password)
            check, reason = self._api.connect()
            if not check:
                logger.error(f"[{self.group_id}] Conexión fallida: {reason}")
                self._connected = False
                return False
            self._api.change_balance(self.account_type)
            self._connected = True
            logger.info(f"[{self.group_id}] ✅ {self.broker_type.upper()} ({self.account_type})")
            return True
        except Exception as e:
            logger.error(f"[{self.group_id}] connect error: {e}")
            self._connected = False
            return False

    def start_heartbeat(self):
        if self._hb_thread and self._hb_thread.is_alive():
            return
        self._hb_running = True
        self._hb_thread = threading.Thread(
            target=self._heartbeat_loop, daemon=True, name=f"hb-{self.group_id}")
        self._hb_thread.start()
        # Iniciar poller de resultados
        self._start_result_poller()
        logger.info(f"[{self.group_id}] 💓 Heartbeat iniciado (cada {HEARTBEAT_INTERVAL}s)")

    def stop_heartbeat(self):
        self._hb_running = False
        self._poller_running = False

    def _heartbeat_loop(self):
        while self._hb_running:
            time.sleep(HEARTBEAT_INTERVAL)
            try:
                if not self._is_alive():
                    logger.warning(f"[{self.group_id}] 💔 Conexión perdida — reconectando...")
                    self._reconnect_with_backoff()
            except Exception as e:
                logger.error(f"[{self.group_id}] Heartbeat error: {e}")

    def _is_alive(self) -> bool:
        try:
            if not self._api:
                return False
            return bool(self._api.check_connect())
        except Exception:
            return False

    def _reconnect_with_backoff(self):
        if self._reconnecting:
            return
        self._reconnecting = True
        self._connected = False
        wait = RECONNECT_BASE_WAIT
        for attempt in range(1, MAX_RECONNECT_TRIES + 1):
            logger.info(f"[{self.group_id}] 🔄 Intento {attempt}/{MAX_RECONNECT_TRIES} ({wait}s)...")
            time.sleep(wait)
            try:
                with self._lock:
                    ok = self._do_connect()
                if ok:
                    logger.info(f"[{self.group_id}] ✅ Reconectado en intento {attempt}")
                    try:
                        self._api.update_ACTIVES_OPCODE()
                    except Exception:
                        pass
                    self._reconnecting = False
                    if self.on_reconnect:
                        try:
                            self.on_reconnect()
                        except Exception:
                            pass
                    return
            except Exception as e:
                logger.error(f"[{self.group_id}] Reconexión {attempt} error: {e}")
            wait = min(wait * 2, 120)
        logger.error(f"[{self.group_id}] ❌ No se pudo reconectar tras {MAX_RECONNECT_TRIES} intentos")
        self._reconnecting = False

    def ensure_connected(self):
        if self._is_alive():
            return
        if self._reconnecting:
            for _ in range(30):
                time.sleep(2)
                if self._connected and not self._reconnecting:
                    return
        else:
            self._reconnect_with_backoff()

    def disconnect(self):
        self._hb_running = False
        self._poller_running = False
        try:
            if self._api:
                self._api.api.close()
        except Exception:
            pass
        self._connected = False

    def is_connected(self) -> bool:
        return self._connected and self._api is not None

    def get_balance(self) -> float:
        try:
            return self._api.get_balance()
        except Exception:
            return 0.0

    def get_raw_api(self):
        return self._api

    # ── Callbacks para resultados en TIEMPO REAL ────────────────────────────

    def register_result_callback(self, order_id: int, callback: Callable[[Optional[float]], None]):
        """Registra callback que se dispara cuando llega el resultado."""
        with self._result_lock:
            self._result_callbacks[order_id] = callback

    def _start_result_poller(self):
        """Inicia thread que consulta resultados cada 0.5s."""
        if self._poller_thread and self._poller_thread.is_alive():
            return
        self._poller_running = True
        self._poller_thread = threading.Thread(
            target=self._poll_results_fast, daemon=True, name=f"poller-{self.group_id}")
        self._poller_thread.start()

    def _poll_results_fast(self):
        """Poller rápido: consulta resultados cada 0.5s en lugar de 2s."""
        while self._poller_running and self._connected:
            try:
                with self._result_lock:
                    order_ids = list(self._result_callbacks.keys())
                
                if not order_ids:
                    time.sleep(0.5)
                    continue

                # Consultar últimas operaciones
                try:
                    info = self._api.get_optioninfo_v2(100)  # últimas 100
                except Exception:
                    info = None

                if not info:
                    time.sleep(0.5)
                    continue

                opts = []
                if isinstance(info, dict):
                    opts = info.get("options", info.get("data", []))
                elif isinstance(info, list):
                    opts = info

                # Procesar cada callback registrado
                with self._result_lock:
                    for opt in opts:
                        if not isinstance(opt, dict):
                            continue
                        
                        oid = opt.get("id") or opt.get("option_id") or opt.get("order_id")
                        if not oid or int(oid) not in self._result_callbacks:
                            continue

                        # Extraer resultado
                        status = str(opt.get("status", opt.get("win", ""))).lower()
                        profit = opt.get("profit") or opt.get("win_amount") or 0
                        amount = opt.get("amount") or opt.get("price") or 0

                        if status in ("win", "won"):
                            result = float(profit) if profit else float(amount or 0)
                        elif status in ("loose", "loss", "lose", "lost"):
                            result = -abs(float(amount or profit or 0))
                        else:
                            continue  # Todavía pendiente

                        # Disparar callback
                        callback = self._result_callbacks.pop(int(oid), None)
                        if callback:
                            try:
                                callback(result)
                                logger.info(f"[{self.group_id}] 🔔 Resultado rápido id={oid}: {result:+.4f}")
                            except Exception as e:
                                logger.error(f"[{self.group_id}] Callback error: {e}")

            except Exception as e:
                logger.debug(f"[{self.group_id}] Poller error: {e}")
            
            time.sleep(0.5)  # Consultar cada 500ms en lugar de 2s

    def check_digital_open(self, asset: str, timeout: float = 5.0) -> bool:
        """Verifica si activo digital está abierto consultando get_all_open_time."""
        try:
            raw = self._api.get_all_open_time()
            dig = raw.get("digital", {})
            info = dig.get(asset, {})
            return bool(info.get("open", False))
        except Exception:
            return False

    # ── Compra ────────────────────────────────────────────────────────────────

    def buy(self, asset: str, amount: float, direction: str,
            expiration: int, mode: str = "binary", on_result: Callable = None) -> tuple[bool, Optional[int], str]:
        """Retorna (ok, order_id, actual_mode_used). Si on_result → callback con resultado rápido."""
        with self._lock:
            self.ensure_connected()
            try:
                if mode == "digital":
                    ok, oid = self._buy_digital(asset, amount, direction, expiration)
                    if ok:
                        if on_result:
                            self.register_result_callback(oid, on_result)
                        return True, oid, "digital"
                    # Fallback digital → binary
                    logger.warning(f"[{self.group_id}] digital falló '{asset}', intentando binary...")
                    ok, oid = self._buy_binary(asset, amount, direction, expiration)
                    if ok:
                        if on_result:
                            self.register_result_callback(oid, on_result)
                        return True, oid, "binary"
                else:
                    ok, oid = self._buy_binary(asset, amount, direction, expiration)
                    if ok:
                        if on_result:
                            self.register_result_callback(oid, on_result)
                        return True, oid, "binary"
                    # Fallback binary → digital
                    logger.warning(f"[{self.group_id}] binary falló '{asset}', intentando digital...")
                    ok, oid = self._buy_digital(asset, amount, direction, expiration)
                    if ok:
                        if on_result:
                            self.register_result_callback(oid, on_result)
                        return True, oid, "digital"
                return False, None, mode
            except Exception as e:
                logger.error(f"[{self.group_id}] buy() exception '{asset}': {e}")
                return False, None, mode

    def _buy_binary(self, asset: str, amount: float,
                    direction: str, expiration: int) -> tuple[bool, Optional[int]]:
        """
        Compra binary intentando primero pares REALES (sin -OTC) luego OTC.
        Prioridad: Real > OTC
        """
        au = asset.upper().replace("-OTC", "").replace("-OP", "").strip()

        # Obtener base limpia
        base_clean = au
        if "-" in au:
            base_clean = au.split("-")[0]

        variants = []

        # 1) Buscar en mapa de índices (tienen prioridad)
        if base_clean in INDEX_BINARY_VARIANTS:
            # Para índices: mantener el orden del mapa (OTC primero)
            variants = INDEX_BINARY_VARIANTS[base_clean]
        elif any(c.isdigit() for c in base_clean):
            # Índice desconocido: intentar con -OTC
            variants = [base_clean + "-OTC", base_clean]
        else:
            # Forex: PRIMERO REAL, luego OTC
            real_name = _resolve_forex_real(asset)
            otc_name = asset if "-OTC" in asset.upper() else asset + "-OTC"
            variants = [real_name, otc_name, asset]

        logger.info(f"[{self.group_id}] 🔍 BINARY variants para '{asset}': {variants}")

        for name in variants:
            try:
                status, order_id = self._api.buy(amount, name, direction, expiration)
                if status:
                    logger.info(f"[{self.group_id}] ✅ BINARY: {name} "
                                f"{direction.upper()} ${amount} exp={expiration}m id={order_id}")
                    return True, order_id
                else:
                    logger.warning(f"[{self.group_id}] binary status=False '{name}'")
            except Exception as e:
                logger.warning(f"[{self.group_id}] binary error '{name}': {e}")

        logger.warning(f"[{self.group_id}] ❌ BINARY rechazado: {asset}")
        return False, None

    def _buy_digital(self, asset: str, amount: float,
                     direction: str, expiration: int) -> tuple[bool, Optional[int]]:
        """
        Compra digital intentando PRIMERO pares REALES sin -OTC, luego OTC.
        Solo acepta 1m o 5m.
        """
        au = asset.upper()

        # Ajustar expiración a 1m o 5m
        if expiration not in (1, 5):
            exp_dig = 1 if expiration < 3 else 5
            logger.warning(f"[{self.group_id}] ⚠️  Digital solo acepta 1m/5m — "
                           f"ajustando {expiration}m → {exp_dig}m")
        else:
            exp_dig = expiration

        # Quitar -OTC para obtener base limpia
        base = au.replace("-OTC", "").replace("-OP", "").strip()

        # NO intentar índices en digital (solo tienen binary/turbo)
        if any(c.isdigit() for c in base):
            logger.info(f"[{self.group_id}] ℹ️  '{asset}' es índice → no disponible en digital")
            return False, None

        # PRIMERO: Pares REALES (sin -OTC)
        # LUEGO: Pares OTC como fallback
        real_name = _resolve_forex_real(asset)
        variants = [real_name]  # Intentar REAL primero
        
        if "-OTC" in au or base + "-OTC" != real_name:
            variants.append(base + "-OTC")  # Fallback a OTC

        logger.info(f"[{self.group_id}] 🔍 DIGITAL variants para '{asset}': {variants}")

        for name in variants:
            try:
                status, order_id = self._api.buy_digital_spot_v2(
                    name, amount, direction, exp_dig)
                
                # Verificar si es error
                order_is_error = (
                    not order_id
                    or order_id == "error"
                    or isinstance(order_id, dict)
                    or str(order_id).lower() == "false"
                )
                
                if status and not order_is_error:
                    logger.info(f"[{self.group_id}] ✅ DIGITAL: {name} "
                                f"{direction.upper()} ${amount} exp={exp_dig}m id={order_id}")
                    return True, order_id
                else:
                    err_msg = order_id.get("message","") if isinstance(order_id, dict) else str(order_id)
                    logger.warning(f"[{self.group_id}] digital status=False '{name}' → {err_msg}")
            except Exception as e:
                logger.warning(f"[{self.group_id}] digital error '{name}': {e}")

        logger.warning(f"[{self.group_id}] ❌ DIGITAL rechazado: {asset}")
        return False, None

    # ── Resultado ─────────────────────────────────────────────────────────────

    def check_win(self, order_id: int, mode: str = "binary",
                  timeout: int = 120) -> Optional[float]:
        """Espera resultado - usa callback si está registrado, sino polea cada 0.5s."""
        result_container = {"result": None, "done": False}
        
        def on_result(value):
            result_container["result"] = value
            result_container["done"] = True

        # Registrar callback para resultado rápido
        self.register_result_callback(order_id, on_result)
        
        deadline = time.time() + timeout
        logger.info(f"[{self.group_id}] ⏳ Esperando resultado {mode} id={order_id}...")
        
        while time.time() < deadline:
            if result_container["done"]:
                logger.info(f"[{self.group_id}] 💰 Resultado rápido id={order_id}: {result_container['result']:+.4f}")
                return result_container["result"]
            
            # Fallback: chequeo manual cada 1s si el poller falla
            try:
                r = (self._check_win_digital(order_id)
                     if mode == "digital"
                     else self._check_win_binary(order_id))
                if r is not None:
                    logger.info(f"[{self.group_id}] 💰 Resultado manual id={order_id}: {r:+.4f}")
                    result_container["done"] = True
                    return r
            except Exception as e:
                logger.debug(f"check_win poll: {e}")
            
            time.sleep(0.5)  # Polear cada 500ms en lugar de 2s
        
        logger.warning(f"[{self.group_id}] ⚠️  Timeout id={order_id}")
        with self._result_lock:
            self._result_callbacks.pop(order_id, None)
        return None

    def _check_win_binary(self, order_id: int) -> Optional[float]:
        """Busca resultado de opción binaria por múltiples métodos."""
        # Método 1: check_win_v3
        try:
            result = self._api.check_win_v3(order_id)
            if result is not None:
                if isinstance(result, tuple):
                    amount, is_win = result
                    return float(amount) if is_win else -abs(float(amount))
                val = float(result)
                if val != 0.0:
                    return val
        except Exception:
            pass

        # Método 2: get_optioninfo_v2 (más confiable)
        try:
            info = self._api.get_optioninfo_v2(50)
            opts = []
            if isinstance(info, dict):
                opts = info.get("options", info.get("data", []))
            elif isinstance(info, list):
                opts = info
            for opt in opts:
                if not isinstance(opt, dict):
                    continue
                oid = opt.get("id") or opt.get("option_id") or opt.get("order_id")
                if str(oid) == str(order_id):
                    status = str(opt.get("status", opt.get("win", ""))).lower()
                    profit = opt.get("profit") or opt.get("win_amount")
                    amount = opt.get("amount") or opt.get("price")
                    if status in ("win", "won"):
                        return float(profit) if profit is not None else float(amount or 0)
                    elif status in ("loose", "loss", "lose", "lost"):
                        return -abs(float(amount or profit or 0))
                    elif profit is not None:
                        return float(profit)
        except Exception:
            pass

        # Método 3: get_optioninfo v1
        try:
            info = self._api.get_optioninfo(50)
            opts = info if isinstance(info, list) else []
            for opt in opts:
                if not isinstance(opt, dict):
                    continue
                oid = opt.get("id") or opt.get("option_id")
                if str(oid) == str(order_id):
                    status = str(opt.get("win", opt.get("status", ""))).lower()
                    profit = opt.get("profit") or opt.get("win_amount")
                    amount = opt.get("amount") or opt.get("price")
                    if status in ("win", "won", "1", "true"):
                        return float(profit if profit is not None else amount or 0)
                    elif status in ("loose", "loss", "lose", "lost", "0", "false"):
                        return -abs(float(amount or profit or 0))
        except Exception:
            pass

        return None

    def _check_win_digital(self, order_id: int) -> Optional[float]:
        """Busca resultado de opción digital."""
        try:
            check, win = self._api.check_win_digital_v2(order_id)
            if check and win is not None:
                return float(win)
        except Exception:
            pass
        try:
            result = self._api.check_win_digital_v3(order_id)
            if result is not None:
                return float(result)
        except Exception:
            pass
        return None


# ─── BrokerPool ───────────────────────────────────────────────────────────────

class BrokerPool:
    def __init__(self):
        self._sessions: dict[str, BrokerSession] = {}
        self._lock = threading.Lock()
        self._default_session: Optional[BrokerSession] = None
        self._default_config: dict = {}

    def init_default(self, broker_config: dict):
        self._default_config = dict(broker_config)
        session = self._make_session("_default_", broker_config)
        if session:
            self._default_session = session
            session.start_heartbeat()
            from asset_db import asset_db
            def _on_reconnect():
                logger.info("🔄 Reconectado — refrescando AssetDB...")
                try:
                    asset_db._api    = session.get_raw_api()
                    asset_db._broker = session
                    asset_db._refresh()
                except Exception as e:
                    logger.error(f"AssetDB refresh post-reconexión: {e}")
            session.on_reconnect = _on_reconnect
            asset_db.init(session.get_raw_api(), broker_session=session)
            logger.info(f"✅ Broker global listo "
                        f"({broker_config.get('broker','iqoption').upper()} | "
                        f"{broker_config.get('account_type','PRACTICE')})")

    def _make_session(self, group_id: str, cfg: dict) -> Optional[BrokerSession]:
        sc = {
            "id":           group_id,
            "broker":       cfg.get("broker", "iqoption"),
            "email":        cfg.get("email", ""),
            "password":     cfg.get("password", ""),
            "account_type": cfg.get("account_type", "PRACTICE"),
        }
        if not sc["email"]:
            return None
        s = BrokerSession(sc)
        return s if s.connect() else None

    def _session_key(self, cfg: dict) -> str:
        return f"{cfg.get('broker','iqoption')}:{cfg.get('email','')}"

    def get_session(self, group_config: dict) -> Optional[BrokerSession]:
        grp_email     = (group_config.get("email") or "").strip()
        default_email = self._default_config.get("email", "")
        if grp_email and grp_email != default_email:
            key = self._session_key(group_config)
            with self._lock:
                if key not in self._sessions:
                    s = self._make_session(group_config["id"], group_config)
                    if s:
                        s.start_heartbeat()
                        self._sessions[key] = s
                return self._sessions.get(key) or self._default_session
        return self._default_session

    def get_balance(self, group_config: dict = None) -> float:
        s = self.get_session(group_config) if group_config else self._default_session
        if s and s.is_connected():
            try:
                return s.get_balance()
            except Exception:
                pass
        return 0.0

    def buy(self, group_config, asset, amount, direction, expiration, mode="binary", on_result=None):
        s = self.get_session(group_config)
        if not s:
            logger.error("BrokerPool: sin sesión")
            return False, None, mode
        return s.buy(asset, amount, direction, expiration, mode, on_result=on_result)

    def check_win(self, group_config, order_id, mode="binary", timeout=120):
        s = self.get_session(group_config)
        if not s:
            return None
        return s.check_win(order_id, mode, timeout=timeout)

    def is_connected(self, group_config: dict = None) -> bool:
        if group_config:
            s = self.get_session(group_config)
            return s is not None and s.is_connected()
        return (self._default_session is not None
                and self._default_session.is_connected())

    def update_default(self, updates: dict):
        self._default_config.update(updates)
        if self._default_session:
            self._default_session.stop_heartbeat()
            self._default_session.disconnect()
        session = self._make_session("_default_", self._default_config)
        if session:
            self._default_session = session
            session.start_heartbeat()
            from asset_db import asset_db
            asset_db.init(session.get_raw_api(), broker_session=session)

    def disconnect_all(self):
        if self._default_session:
            self._default_session.stop_heartbeat()
            self._default_session.disconnect()
        for s in self._sessions.values():
            s.stop_heartbeat()
            s.disconnect()
