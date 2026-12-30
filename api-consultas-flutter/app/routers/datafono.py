"""
Router para Datáfono Credibanco TEF (online y sin internet / contingencia QR).

Se comunica exclusivamente vía HTTP con ms-pos-payment-service (Go :8090),
sin tocar su base de datos SQLite interna:
  - GET  /datafono/estado-conectividad
  - POST /datafono/crear-tef             -> POST :8090/api/v1/payment/tef
  - POST /datafono/contingencia/{tef_id} -> POST :8090/api/v1/payment/tef/{tefId}/contingencia

Las notificaciones asíncronas de aprobación/rechazo llegan desde
ms-pos-status-payment-service (Go :8091) vía app.services.tef_status_listener.
"""
from __future__ import annotations

import socket
import time
import uuid
from typing import Any, List, Optional

import httpx
from fastapi import APIRouter
from pydantic import BaseModel

from app.config import settings
from app.database import database, database_registry
from app.services.tef_status_listener import (
    aplicar_medio_datafono_en_bd,
    disparar_fe_post_datafono,
    register_pending_tef,
)
from app.ws_notifications import notification_hub

router = APIRouter()


class CrearTefRequest(BaseModel):
    cara: int = 0
    movimiento_id: int = 0
    monto: float
    montos_detalle_pago: Optional[List[float]] = None
    producto: str = ""
    galones: float = 0.0
    business_type: str = "COMBUSTIBLE"  # COMBUSTIBLE | CANASTILLA | KIOSCO
    forzar_contingencia: bool = False
    terminal_id: Optional[str] = None


class ConfirmarContingenciaRequest(BaseModel):
    accion: str  # ACEPTADA | CANCELADA
    cara: int = 0
    movimiento_id: int = 0


async def _hay_internet_rapido() -> bool:
    """Verificación rápida de salida a internet (timeout 1.5s) para decidir modo online vs QR contingencia."""
    try:
        conn = socket.create_connection(("8.8.8.8", 53), timeout=1.5)
        conn.close()
        return True
    except OSError:
        return False


async def _resolver_contexto_pos(cara: int, movimiento_id: int, terminal_override: Optional[str]):
    """Obtiene edsCode, islaCode, posCode, jornadaId, idPromotor y terminalId desde PostgreSQL."""
    # 1. Empresa / EDS
    emp_row = await database.fetch_one("SELECT id FROM empresas LIMIT 1")
    eds_code = int(emp_row["id"]) if emp_row else 1

    # 2. Equipo / POS
    eq_row = await database.fetch_one("SELECT id FROM equipos LIMIT 1")
    pos_code = int(eq_row["id"]) if eq_row else 1

    # 3. Jornada y promotor activo
    jornada_id = "0"
    id_promotor = "0"
    jor_row = await database.fetch_one(
        """
        SELECT j.grupo_jornada, j.personas_id, p.identificacion
        FROM jornadas j
        LEFT JOIN personas p ON p.id = j.personas_id
        WHERE j.fecha_fin IS NULL
        ORDER BY j.id DESC
        LIMIT 1
        """
    )
    if jor_row:
        jornada_id = str(jor_row["grupo_jornada"] or "0")
        ident = str(jor_row["identificacion"] or "").strip()
        id_promotor = ident if ident else str(jor_row["personas_id"] or "0")

    # 4. Isla desde surtidores_detalles (si cara > 0)
    isla_code = 1
    if cara > 0:
        try:
            isla_row = await database.fetch_one(
                "SELECT isla FROM surtidores_detalles WHERE cara = :cara LIMIT 1",
                {"cara": cara},
            )
            if isla_row and isla_row["isla"]:
                isla_code = int(isla_row["isla"])
        except Exception:
            isla_code = 1

    # 5. Terminal Credibanco real (override -> terminales_adquirientes.terminal por cara/ACTIVE -> datafonos.datafonos -> .env fallback)
    terminal_id = (terminal_override or "").strip()
    if not terminal_id and cara > 0:
        try:
            t_cara = await database.fetch_one(
                """
                SELECT t.codigo_terminal
                FROM terminales_adquirientes.terminal t
                INNER JOIN terminales_adquirientes.terminal_cara tc ON tc.terminal_id = t.terminal_id
                WHERE tc.cara = :cara
                  AND UPPER(COALESCE(t.estado, 'ACTIVE')) IN ('A', 'ACTIVE', 'ACTIVO')
                ORDER BY t.contingencia ASC, t.terminal_id ASC
                LIMIT 1
                """,
                {"cara": cara},
            )
            if t_cara and t_cara["codigo_terminal"]:
                terminal_id = str(t_cara["codigo_terminal"]).strip()
        except Exception:
            pass
    if not terminal_id:
        try:
            t_row = await database.fetch_one(
                """
                SELECT codigo_terminal FROM terminales_adquirientes.terminal
                WHERE UPPER(COALESCE(estado, 'ACTIVE')) IN ('A', 'ACTIVE', 'ACTIVO')
                ORDER BY contingencia ASC, terminal_id ASC LIMIT 1
                """
            )
            if t_row and t_row["codigo_terminal"]:
                terminal_id = str(t_row["codigo_terminal"]).strip()
        except Exception:
            pass
    if not terminal_id:
        try:
            t_row = await database.fetch_one(
                """
                SELECT codigo_terminal FROM datafonos.datafonos
                WHERE COALESCE(ind_activo, true) = true
                ORDER BY id_datafono ASC LIMIT 1
                """
            )
            if t_row and t_row["codigo_terminal"]:
                terminal_id = str(t_row["codigo_terminal"]).strip()
        except Exception:
            pass
    if not terminal_id:
        terminal_id = settings.DATAFONO_CREDIBANCO_TERMINAL_ID

    # 6. Resolver producto si falta y existe movimiento_id
    producto_bd = ""
    if movimiento_id > 0:
        try:
            p_row = await database.fetch_one(
                """
                SELECT p.descripcion
                FROM ct_movimientos_detalles cmd
                LEFT JOIN productos p ON p.id = cmd.productos_id
                WHERE cmd.movimientos_id = :mid
                ORDER BY cmd.id ASC LIMIT 1
                """,
                {"mid": movimiento_id},
            )
            if p_row and p_row["descripcion"]:
                producto_bd = str(p_row["descripcion"]).strip()
        except Exception:
            pass

    return {
        "eds_code": eds_code,
        "isla_code": isla_code,
        "pos_code": pos_code,
        "jornada_id": jornada_id,
        "id_promotor": id_promotor,
        "terminal_id": terminal_id,
        "producto_bd": producto_bd,
    }


@router.get("/terminales")
async def listar_terminales_datafono():
    """
    Lista los datáfonos reales configurados en PostgreSQL:
      1) terminales_adquirientes.terminal (esquema oficial Credibanco NEXGO-N86)
      2) datafonos.datafonos (respaldo si la primera está vacía)
    Si no hay ninguno en BD, devuelve el terminal por defecto del .env.
    """
    terminales: list[dict[str, Any]] = []
    vistos: set[str] = set()

    # 1. Tabla oficial terminales_adquirientes.terminal
    try:
        rows = await database.fetch_all(
            """
            SELECT t.terminal_id, t.codigo_terminal,
                   COALESCE(t.numero_serial, '') AS serial,
                   COALESCE(t.codigo_modelo, 'DATÁFONO') AS modelo,
                   COALESCE(t.estado, 'ACTIVE') AS estado,
                   COALESCE(t.contingencia, false) AS contingencia
            FROM terminales_adquirientes.terminal t
            WHERE UPPER(COALESCE(t.estado, 'ACTIVE')) IN ('A', 'ACTIVE', 'ACTIVO')
            ORDER BY t.contingencia ASC, t.terminal_id ASC
            """
        )
        for r in rows:
            cod = str(r["codigo_terminal"] or "").strip()
            if not cod or cod in vistos:
                continue
            vistos.add(cod)
            modelo = str(r["modelo"] or "DATÁFONO").strip()
            es_cont = bool(r["contingencia"])
            desc = f"{modelo} ({'Contingencia' if es_cont else 'Principal'})"
            terminales.append(
                {
                    "codigo_terminal": cod,
                    "serial": str(r["serial"] or "").strip(),
                    "descripcion": desc,
                    "estado": str(r["estado"] or "ACTIVE").strip().upper(),
                    "contingencia": es_cont,
                    "activo": True,
                }
            )
    except Exception as e:
        print(f"[DATAFONO] Error leyendo terminales_adquirientes.terminal: {e}")

    # 2. Respaldo: datafonos.datafonos
    if not terminales:
        try:
            rows = await database.fetch_all(
                """
                SELECT id_datafono, codigo_terminal,
                       COALESCE(serial, '') AS serial,
                       COALESCE(descripcion, codigo_terminal) AS descripcion
                FROM datafonos.datafonos
                WHERE COALESCE(ind_activo, true) = true
                ORDER BY id_datafono ASC
                """
            )
            for r in rows:
                cod = str(r["codigo_terminal"] or "").strip()
                if not cod or cod in vistos:
                    continue
                vistos.add(cod)
                terminales.append(
                    {
                        "codigo_terminal": cod,
                        "serial": str(r["serial"] or "").strip(),
                        "descripcion": str(r["descripcion"] or cod).strip(),
                        "estado": "ACTIVE",
                        "contingencia": False,
                        "activo": True,
                    }
                )
        except Exception:
            pass

    # 3. Fallback .env solo si la BD no tiene ningún terminal configurado
    default_tid = (settings.DATAFONO_CREDIBANCO_TERMINAL_ID or "").strip()
    if not terminales and default_tid:
        terminales.append(
            {
                "codigo_terminal": default_tid,
                "serial": "",
                "descripcion": f"Datáfono Principal ({default_tid})",
                "estado": "ACTIVE",
                "contingencia": False,
                "activo": True,
            }
        )

    return {
        "exito": True,
        "terminales": terminales,
        "default_terminal": terminales[0]["codigo_terminal"] if terminales else default_tid,
    }


@router.get("/estado-conectividad")
async def estado_conectividad_datafono():
    """Informa a Flutter si hay internet y si el servicio Go ms-pos-payment-service (:8090) está activo."""
    internet_ok = await _hay_internet_rapido()
    payment_service_ok = False
    try:
        url = f"{settings.POS_PAYMENT_URL.rstrip('/')}/health"
        async with httpx.AsyncClient(timeout=2.5) as client:
            r = await client.get(url)
            payment_service_ok = r.status_code == 200
    except Exception:
        payment_service_ok = False

    return {
        "internet": internet_ok,
        "payment_service": payment_service_ok,
        "modo_sugerido": "ONLINE" if internet_ok else "CONTINGENCIA_QR",
        "payment_url": settings.POS_PAYMENT_URL,
    }


@router.post("/crear-tef")
async def crear_tef_credibanco(req: CrearTefRequest):
    """
    Crea una transacción TEF Credibanco llamando a ms-pos-payment-service (:8090).
    Soporta Pago Único, Pago Mixto, modo Online y modo Contingencia QR (sin internet).
    """
    if req.monto <= 0:
        return {"exito": False, "mensaje": "El monto de la venta debe ser mayor a $0"}

    try:
        ctx = await _resolver_contexto_pos(req.cara, req.movimiento_id, req.terminal_id)
        internet_ok = False if req.forzar_contingencia else await _hay_internet_rapido()
        es_contingencia = req.forzar_contingencia or (not internet_ok)

        # Movimiento provisional positivo si la venta aún está en curso (Go rechaza movimientoId <= 0)
        mov_id = req.movimiento_id if req.movimiento_id > 0 else int(time.time() * 1000) % 1_000_000_000

        # Montos detalle (Pago Único vs Pago Mixto)
        montos = [float(m) for m in (req.montos_detalle_pago or []) if m and float(m) > 0]
        if not montos:
            montos = [float(req.monto)]
        es_mixto = len(montos) > 1

        detalle_pago = [
            {
                "tefId": str(uuid.uuid4()),
                "correlationId": str(uuid.uuid4()),
                "valor": m,
            }
            for m in montos
        ]

        btype = (req.business_type or "COMBUSTIBLE").strip().upper()
        producto_nombre = (req.producto or "").strip() or ctx["producto_bd"] or btype

        payload: dict[str, Any] = {
            "terminalId": ctx["terminal_id"],
            "idPromotor": ctx["id_promotor"],
            "movimientoInfo": {
                "jornadaId": ctx["jornada_id"],
                "movimientoId": mov_id,
            },
            "posInfo": {
                "edsCode": ctx["eds_code"],
                "islaCode": ctx["isla_code"],
                "caraNumber": req.cara if btype == "COMBUSTIBLE" else 0,
                "posCode": ctx["pos_code"],
            },
            "ventaInfo": {
                "valorIAC": 0,
                "valorIVA": 0,
                "valorVenta": float(req.monto),
                "pagoMixto": es_mixto,
                "detallePago": detalle_pago,
                "businessLine": [
                    {
                        "businessType": btype,
                        "producto": producto_nombre,
                        "subtotal": float(req.monto),
                    }
                ],
            },
        }
        if es_contingencia:
            payload["isContingencia"] = True

        url = f"{settings.POS_PAYMENT_URL.rstrip('/')}/api/v1/payment/tef"
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Correlation-Id": str(uuid.uuid4()),
        }
        print(
            f"[DATAFONO] POST {url} cara={req.cara} mov={mov_id} monto={req.monto} "
            f"mixto={es_mixto} contingencia={es_contingencia}"
        )

        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(url, json=payload, headers=headers)

        if resp.status_code in (200, 201):
            data = resp.json()
            tef_id = str(data.get("tefId") or data.get("tef_id") or "")
            is_cont_resp = bool(data.get("isContingencia", es_contingencia))
            qr_contenido = str(data.get("qrContenido") or "")
            expired_at = int(data.get("expiredAt") or 0)
            detalle_resp = data.get("detallePago") or []

            # Registrar TEF(s) pendientes para correlacionar cuando llegue el WS :8091
            meta = {
                "cara": req.cara,
                "movimiento_id": req.movimiento_id,
                "monto": req.monto,
                "business_type": btype,
                "es_contingencia": is_cont_resp,
            }
            if detalle_resp and isinstance(detalle_resp, list):
                for dp in detalle_resp:
                    if isinstance(dp, dict) and dp.get("tefId"):
                        register_pending_tef(str(dp["tefId"]), meta)
            if tef_id:
                register_pending_tef(tef_id, meta)

            return {
                "exito": True,
                "is_contingencia": is_cont_resp,
                "tef_id": tef_id,
                "qr_contenido": qr_contenido,
                "expired_at": expired_at,
                "cara": int(data.get("caraNumber") or req.cara),
                "detalle_pago": detalle_resp,
                "mensaje": (
                    "QR de contingencia generado (sin internet)"
                    if is_cont_resp
                    else "Transacción enviada al datáfono Credibanco"
                ),
            }

        # Error RFC 9457 (Problem Details)
        try:
            err_json = resp.json()
            detail = err_json.get("detail") or err_json.get("title") or resp.text[:240]
        except Exception:
            detail = resp.text[:240] or f"HTTP {resp.status_code}"
        print(f"[DATAFONO] Error {resp.status_code} creando TEF: {detail}")
        return {"exito": False, "mensaje": f"Datáfono: {detail}", "status": resp.status_code}

    except httpx.ConnectError:
        return {
            "exito": False,
            "mensaje": f"No hay conexión con el servicio de datáfono ({settings.POS_PAYMENT_URL}). Verifique que ms-pos-payment-service esté activo.",
        }
    except Exception as e:
        print(f"[DATAFONO] Excepción creando TEF: {e}")
        return {"exito": False, "mensaje": f"Error iniciando pago datáfono: {e}"}


@router.post("/contingencia/{tef_id}")
async def confirmar_contingencia_tef(tef_id: str, req: ConfirmarContingenciaRequest):
    """
    Confirma (ACEPTADA) o cancela (CANCELADA) una transacción TEF en contingencia QR
    hacia ms-pos-payment-service (:8090). Si es ACEPTADA, aplica DATAFONO en PostgreSQL.
    """
    accion = (req.accion or "").strip().upper()
    if accion not in ("ACEPTADA", "CANCELADA"):
        return {"exito": False, "mensaje": "Acción inválida (use ACEPTADA o CANCELADA)"}

    try:
        url = f"{settings.POS_PAYMENT_URL.rstrip('/')}/api/v1/payment/tef/{tef_id}/contingencia"
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Correlation-Id": str(uuid.uuid4()),
        }
        print(f"[DATAFONO] POST {url} accion={accion}")
        async with httpx.AsyncClient(timeout=12.0) as client:
            resp = await client.post(url, json={"accion": accion}, headers=headers)

        if resp.status_code in (200, 201):
            if accion == "ACEPTADA":
                await aplicar_medio_datafono_en_bd(
                    cara=req.cara,
                    movimiento_id=req.movimiento_id,
                    autorizacion=f"QR-{tef_id[:8].upper()}",
                    franquicia="DATAFONO",
                    tipo_cuenta="CONTINGENCIA_QR",
                )
                if req.movimiento_id > 0:
                    await disparar_fe_post_datafono(
                        movimiento_id=req.movimiento_id,
                        cara=req.cara,
                    )
                await notification_hub.broadcast(
                    {
                        "type": "tef_result",
                        "severity": "success",
                        "title": "Pago Datáfono Confirmado (Contingencia)",
                        "message": f"TEF {tef_id[:8]}… confirmado en modo sin internet",
                        "tef_id": tef_id,
                        "aprobado": True,
                        "cara": req.cara,
                        "movimiento_id": req.movimiento_id,
                    }
                )
            return {
                "exito": True,
                "accion": accion,
                "tef_id": tef_id,
                "mensaje": (
                    "Pago en contingencia confirmado"
                    if accion == "ACEPTADA"
                    else "Transacción en contingencia cancelada"
                ),
            }

        try:
            err_json = resp.json()
            detail = err_json.get("detail") or err_json.get("title") or resp.text[:200]
        except Exception:
            detail = resp.text[:200]
        return {"exito": False, "mensaje": f"Error confirmando contingencia: {detail}"}
    except httpx.ConnectError:
        return {"exito": False, "mensaje": "Servicio ms-pos-payment-service no disponible"}
    except Exception as e:
        return {"exito": False, "mensaje": str(e)}
