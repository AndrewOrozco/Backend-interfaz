"""
Cliente WebSocket puente hacia ms-pos-status-payment-service (Go :8091).

Flujo exacto (contrato Terpel Credibanco TEF):
1. ms-pos-status-payment-service lee SQLite tef_sm.registrostefs (estado_id = 3)
   y emite por WS /api/v1/ws/tef:
   {"massageType": "TEF_RESULT" | "SALES_RESULT", "tefId": "...", "autorizationCode": "...", "respuestaTransaccion": {...}}
2. Este servicio procesa el resultado:
   - Si es APROBADO: persiste medio de pago DATAFONO (155) + comprobante en BD PostgreSQL.
   - Envía ACK obligatorio al servicio Go: {"massageType": "SALE_CLOSED", "tefId": "..."}
     para que pase estado_id 3 -> 4 (COMPLETED).
   - Notifica a Flutter en tiempo real vía notification_hub (type = "tef_result").
"""
from __future__ import annotations

import asyncio
import json
from typing import Any, Dict, Optional

from app.config import settings
from app.database import database
from app.ws_notifications import notification_hub

# Registro en memoria de TEFs pendientes (tef_id -> metadata de la venta)
_pending_tefs: Dict[str, Dict[str, Any]] = {}


def register_pending_tef(tef_id: str, meta: Dict[str, Any]) -> None:
    if tef_id:
        _pending_tefs[tef_id] = dict(meta)


def get_pending_tef(tef_id: str) -> Optional[Dict[str, Any]]:
    return _pending_tefs.get(tef_id)


def pop_pending_tef(tef_id: str) -> Optional[Dict[str, Any]]:
    return _pending_tefs.pop(tef_id, None)


def _es_respuesta_aprobada(respuesta: str) -> bool:
    r = (respuesta or "").strip().upper()
    return r in ("COMPLETED", "APPROVED", "APROBADA", "APROBADO", "00", "OK", "SUCCESS")


async def aplicar_medio_datafono_en_bd(
    *,
    cara: int = 0,
    movimiento_id: int = 0,
    autorizacion: str = "",
    franquicia: str = "",
    tipo_cuenta: str = "",
    ultimos_digitos: str = "",
    medio_pago_id: int = 155,
) -> None:
    """
    Aplica el medio de pago DATAFONO (155) + datos de voucher/tarjeta en ventas_curso
    y/o ct_movimientos + ct_movimientos_medios_pagos (sin tocar SQLite del servicio Go).
    """
    try:
        # 1. Actualizar ventas_curso si la venta sigue en curso en una cara
        if cara > 0:
            vc_row = await database.fetch_one(
                "SELECT id, atributos FROM ventas_curso WHERE cara = :cara ORDER BY id DESC LIMIT 1",
                {"cara": cara},
            )
            if vc_row:
                att = vc_row["atributos"]
                if isinstance(att, str):
                    att = json.loads(att) if att.strip() else {}
                elif att is None:
                    att = {}
                else:
                    att = dict(att)

                datos_fac = att.get("DatosFactura")
                if not isinstance(datos_fac, dict):
                    datos_fac = {}
                datos_fac["medio_pago"] = medio_pago_id
                datos_fac["numero_comprobante"] = autorizacion or datos_fac.get("numero_comprobante", "")
                if franquicia:
                    datos_fac["franquicia"] = franquicia
                if tipo_cuenta:
                    datos_fac["tipo_cuenta"] = tipo_cuenta
                if ultimos_digitos:
                    datos_fac["ultimos_digitos"] = ultimos_digitos
                att["DatosFactura"] = datos_fac
                att["statusPump"] = True
                att["datafono"] = False
                att["datafono_aprobado"] = True
                att["medio_pago_editable"] = False

                await database.execute(
                    "UPDATE ventas_curso SET atributos = CAST(:att AS json) WHERE id = :id",
                    {"att": json.dumps(att, ensure_ascii=False), "id": vc_row["id"]},
                )
                print(f"[TEF-BD] ventas_curso cara={cara} actualizado con DATAFONO ({medio_pago_id}) auth={autorizacion}")

        # 2. Actualizar ct_movimientos y ct_movimientos_medios_pagos si ya existe movimiento_id
        if movimiento_id > 0:
            mov_row = await database.fetch_one(
                "SELECT id, atributos FROM ct_movimientos WHERE id = :mid",
                {"mid": movimiento_id},
            )
            if mov_row:
                att = mov_row["atributos"]
                if isinstance(att, str):
                    att = json.loads(att) if att.strip() else {}
                elif att is None:
                    att = {}
                else:
                    att = dict(att)

                datos_fac = att.get("DatosFactura")
                if not isinstance(datos_fac, dict):
                    datos_fac = {}
                datos_fac["medio_pago"] = medio_pago_id
                datos_fac["numero_comprobante"] = autorizacion or datos_fac.get("numero_comprobante", "")
                if franquicia:
                    datos_fac["franquicia"] = franquicia
                if tipo_cuenta:
                    datos_fac["tipo_cuenta"] = tipo_cuenta
                if ultimos_digitos:
                    datos_fac["ultimos_digitos"] = ultimos_digitos
                att["DatosFactura"] = datos_fac
                att["statusPump"] = True
                att["datafono"] = False
                att["datafono_aprobado"] = True
                att["medio_pago_editable"] = False

                await database.execute(
                    """
                    UPDATE ct_movimientos
                    SET atributos = CAST(:att AS json), status_pump = true
                    WHERE id = :mid
                    """,
                    {"att": json.dumps(att, ensure_ascii=False), "mid": movimiento_id},
                )

                # Actualizar medio de pago en ct_movimientos_medios_pagos
                await database.execute(
                    """
                    UPDATE ct_movimientos_medios_pagos
                    SET ct_medios_pagos_id = :mp_id,
                        numero_comprobante = :auth
                    WHERE ct_movimientos_id = :mid
                    """,
                    {
                        "mp_id": medio_pago_id,
                        "auth": autorizacion or "",
                        "mid": movimiento_id,
                    },
                )
                print(f"[TEF-BD] ct_movimientos id={movimiento_id} actualizado con DATAFONO ({medio_pago_id}) auth={autorizacion}")
    except Exception as e:
        print(f"[TEF-BD] Error aplicando DATAFONO en BD (cara={cara}, mov={movimiento_id}): {e}")


async def disparar_fe_post_datafono(*, movimiento_id: int, cara: int = 0) -> None:
    """
    Emite FE (7011) e imprime automáticamente UNA VEZ el datáfono aprobó el pago.
    Solo actúa si el movimiento aún no fue impreso (impreso != 'S').
    """
    if movimiento_id <= 0:
        return
    try:
        mov_row = await database.fetch_one(
            """
            SELECT id, atributos, COALESCE(impreso, 'N') AS impreso,
                   COALESCE(status_pump, false) AS status_pump
            FROM ct_movimientos
            WHERE id = :mid
            """,
            {"mid": movimiento_id},
        )
        if not mov_row:
            return
        if str(mov_row["impreso"] or "").strip().upper() == "S":
            print(f"[TEF-FE] Mov={movimiento_id} ya fue impreso, se omite re-emisión.")
            return

        att = mov_row["atributos"]
        if isinstance(att, str):
            att = json.loads(att) if att.strip() else {}
        elif att is None:
            att = {}
        else:
            att = dict(att)

        # Marcar movimiento como resuelto en ct_movimientos_cliente
        try:
            await database.execute(
                "UPDATE ct_movimientos_cliente SET sincronizado = 2 WHERE id_movimiento = :mid",
                {"mid": movimiento_id},
            )
        except Exception:
            pass

        from app.routers.internal_pumps import _procesar_fe_e_impresion_automatica

        cara_real = cara or int(att.get("cara") or 0)
        print(f"[TEF-FE] Datáfono aprobado -> disparando FE + impresión para mov={movimiento_id} cara={cara_real}")
        asyncio.create_task(
            _procesar_fe_e_impresion_automatica(
                movimiento_id=movimiento_id,
                cara=cara_real,
                atributos=att,
            )
        )
    except Exception as e:
        print(f"[TEF-FE] Error disparando FE post-datáfono mov={movimiento_id}: {e}")


async def _procesar_mensaje_tef(raw_msg: str, ws) -> None:
    try:
        data = json.loads(raw_msg)
    except Exception:
        return
    if not isinstance(data, dict):
        return

    msg_type = str(data.get("massageType") or data.get("messageType") or "").strip().upper()
    if msg_type not in ("TEF_RESULT", "SALES_RESULT"):
        return

    tef_id = str(data.get("tefId") or data.get("tef_id") or "").strip()
    if not tef_id:
        return

    resp_tx = data.get("respuestaTransaccion")
    if not isinstance(resp_tx, dict):
        resp_tx = {}

    respuesta_code = str(
        resp_tx.get("respuesta")
        or data.get("respuesta")
        or resp_tx.get("estado")
        or ""
    ).strip()
    aprobado = _es_respuesta_aprobada(respuesta_code)

    autorizacion = str(
        data.get("autorizationCode")
        or resp_tx.get("codigoAutorizacion")
        or resp_tx.get("autorizationCode")
        or ""
    ).strip()
    franquicia = str(resp_tx.get("franquicia") or "").strip()
    ultimos_digitos = str(resp_tx.get("ultimosDigitosTarjeta") or "").strip()
    tipo_cuenta = str(resp_tx.get("tipoDeCuenta") or "").strip()
    mensaje_resp = str(
        resp_tx.get("mensajeDeRespuesta")
        or ("TRANSACCIÓN APROBADA" if aprobado else "TRANSACCIÓN RECHAZADA")
    ).strip()

    meta = pop_pending_tef(tef_id) or {}
    cara = int(meta.get("cara") or data.get("caraNumber") or 0)
    movimiento_id = int(meta.get("movimiento_id") or 0)

    print(
        f"[TEF-WS] Recibido {msg_type} tefId={tef_id} aprobado={aprobado} "
        f"resp={respuesta_code} franquicia={franquicia} auth={autorizacion} cara={cara} mov={movimiento_id}"
    )

    if aprobado:
        await aplicar_medio_datafono_en_bd(
            cara=cara,
            movimiento_id=movimiento_id,
            autorizacion=autorizacion,
            franquicia=franquicia,
            tipo_cuenta=tipo_cuenta,
            ultimos_digitos=ultimos_digitos,
        )
        if movimiento_id > 0:
            await disparar_fe_post_datafono(
                movimiento_id=movimiento_id,
                cara=cara,
            )

    # Enviar ACK obligatorio al servicio Go ms-pos-status-payment-service (estado 3 -> 4)
    ack = json.dumps({"massageType": "SALE_CLOSED", "tefId": tef_id})
    try:
        await ws.send(ack)
        print(f"[TEF-WS] ACK SALE_CLOSED enviado para tefId={tef_id}")
    except Exception as ack_err:
        print(f"[TEF-WS] Error enviando ACK SALE_CLOSED tefId={tef_id}: {ack_err}")

    # Notificar en tiempo real a Flutter (Windows y celular)
    detalle_tarjeta = " · ".join(
        p for p in [franquicia, f"****{ultimos_digitos}" if ultimos_digitos else "", f"Auth {autorizacion}" if autorizacion else ""]
        if p
    )
    await notification_hub.broadcast(
        {
            "type": "tef_result",
            "severity": "success" if aprobado else "error",
            "title": "Pago Datáfono Aprobado" if aprobado else "Pago Datáfono Rechazado",
            "message": detalle_tarjeta or mensaje_resp,
            "tef_id": tef_id,
            "aprobado": aprobado,
            "respuesta": respuesta_code,
            "mensaje_respuesta": mensaje_resp,
            "autorizacion": autorizacion,
            "franquicia": franquicia,
            "ultimos_digitos": ultimos_digitos,
            "tipo_cuenta": tipo_cuenta,
            "cara": cara,
            "movimiento_id": movimiento_id,
        }
    )


async def tef_status_listener_loop() -> None:
    """Loop resiliente conectado a ws://127.0.0.1:8091/api/v1/ws/tef."""
    try:
        import websockets
    except ImportError:
        print("[TEF-WS] Paquete 'websockets' no instalado; listener TEF deshabilitado.")
        return

    ws_url = settings.POS_STATUS_PAYMENT_WS_URL
    notified_down = False
    while True:
        try:
            async with websockets.connect(ws_url, ping_interval=20, ping_timeout=10) as ws:
                print(f"✅ [TEF-WS] Conectado a ms-pos-status-payment-service ({ws_url})")
                notified_down = False
                async for raw_msg in ws:
                    if isinstance(raw_msg, bytes):
                        raw_msg = raw_msg.decode("utf-8", errors="ignore")
                    await _procesar_mensaje_tef(raw_msg, ws)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            if not notified_down:
                print(f"[TEF-WS] Esperando servicio status-payment en {ws_url} ({exc})")
                notified_down = True
            await asyncio.sleep(5)
