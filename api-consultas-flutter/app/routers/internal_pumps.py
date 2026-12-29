"""
Router interno para integración limpia con lazo-express-go (Arquitectura Hexagonal).
Go maneja hardware/protocolo Gilbarco; Python es el único dueño de PostgreSQL.

Endpoints:
  - POST /internal/pumps/authorize-check : Valida jornada/turno y decide autorización en 70-call
  - POST /internal/pumps/sale-started    : Inserta fila en ventas_curso al iniciar despacho (103)
  - POST /internal/pumps/sale-finished   : Cierra ventas_curso, inserta ct_movimientos y notifica WS
"""
from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Any, Optional

from fastapi import APIRouter
from pydantic import BaseModel

from app.database import database
from app.ws_notifications import notification_hub

logger = logging.getLogger(__name__)
router = APIRouter()


class AuthorizeCheckRequest(BaseModel):
    numeroCara: int
    numeroManguera: int = 1
    modo: str = "JORNADA"


class SaleStartedRequest(BaseModel):
    surtidor: int = 1
    cara: int
    manguera: int = 1
    grado: int = 0
    producto_id: int = 0
    producto: str = ""
    precio: float = 0.0
    promotor_id: int = 0


class SaleFinishedRequest(BaseModel):
    surtidor: int = 1
    cara: int
    manguera: int = 1
    grado: int = 0
    producto_id: int = 0
    producto: str = ""
    precio: float = 0.0
    monto: float = 0.0
    volumen: float = 0.0
    promotor_id: int = 0


async def _get_active_shift() -> dict[str, Any]:
    """Obtiene la jornada y promotor activo actual desde la tabla jornadas."""
    row = await database.fetch_one(
        """
        SELECT j.grupo_jornada, j.personas_id,
               COALESCE(p.nombre, '') AS responsable_nombre,
               COALESCE(p.identificacion, '') AS responsable_identificacion
        FROM jornadas j
        LEFT JOIN personas p ON p.id = j.personas_id
        WHERE j.fecha_fin IS NULL
        ORDER BY j.id DESC
        LIMIT 1
        """
    )
    if not row:
        return {}
    return dict(row)


async def _get_hose_info(cara: int, manguera: int) -> dict[str, Any]:
    """Obtiene configuración de manguera + producto + bodega desde surtidores_detalles."""
    row = await database.fetch_one(
        """
        SELECT sd.id AS configuracion_id, sd.surtidor, sd.cara, sd.manguera,
               COALESCE(sd.grado, 0) AS grado,
               COALESCE(sd.productos_id, 0) AS productos_id,
               sd.bodegas_id,
               sd.bloqueo, sd.salto_lectura, sd.motivo_bloqueo,
               COALESCE(p.descripcion, '') AS producto,
               COALESCE(p.precio, 0) AS precio
        FROM surtidores_detalles sd
        LEFT JOIN productos p ON p.id = sd.productos_id
        WHERE sd.cara = :cara AND (:manguera <= 0 OR sd.manguera = :manguera)
        ORDER BY sd.manguera ASC
        LIMIT 1
        """,
        {"cara": cara, "manguera": manguera},
    )
    if not row and manguera > 0:
        row = await database.fetch_one(
            """
            SELECT sd.id AS configuracion_id, sd.surtidor, sd.cara, sd.manguera,
                   COALESCE(sd.grado, 0) AS grado,
                   COALESCE(sd.productos_id, 0) AS productos_id,
                   sd.bodegas_id,
                   sd.bloqueo, sd.salto_lectura, sd.motivo_bloqueo,
                   COALESCE(p.descripcion, '') AS producto,
                   COALESCE(p.precio, 0) AS precio
            FROM surtidores_detalles sd
            LEFT JOIN productos p ON p.id = sd.productos_id
            WHERE sd.cara = :cara
            ORDER BY sd.manguera ASC
            LIMIT 1
            """,
            {"cara": cara},
        )
    return dict(row) if row else {}


# Estado en memoria de tags RFID escaneados (para modos GLOBAL=2 y POR CARA=3)
_TAG_GLOBAL_PROMOTOR: int = 0
_TAG_CARA_PROMOTORES: dict[int, int] = {}


class RegisterTagRequest(BaseModel):
    promotor_id: int
    cara: int = 0  # 0 = global, >0 = cara específica


@router.post("/register-tag")
async def register_tag(req: RegisterTagRequest):
    """Registra una lectura RFID/iButton de un promotor en turno."""
    global _TAG_GLOBAL_PROMOTOR
    if req.cara > 0:
        _TAG_CARA_PROMOTORES[req.cara] = req.promotor_id
    else:
        _TAG_GLOBAL_PROMOTOR = req.promotor_id
    return {"success": True, "promotor_id": req.promotor_id, "cara": req.cara}


@router.post("/authorize-check")
async def authorize_check(req: AuthorizeCheckRequest):
    """
    Evalúa contra PostgreSQL si la cara puede autorizarse al descolgar (70-call).
    Lee en tiempo real `parametros.tipo_autorizacion`:
      1 = POR JORNADA (SIN_TAG)
      2 = GLOBAL (TAG_GLOBAL)
      3 = POR CARA (TAG_CARA)
    """
    hose = await _get_hose_info(req.numeroCara, req.numeroManguera)
    if not hose:
        return {"autorizar": False, "motivo": "CARA_NO_CONFIGURADA"}

    if hose.get("bloqueo") in ("S", "1", True):
        return {"autorizar": False, "motivo": f"MANGUERA_BLOQUEADA: {hose.get('motivo_bloqueo') or ''}"}
    if hose.get("salto_lectura") in ("S", "1", True):
        return {"autorizar": False, "motivo": "SALTO_DE_LECTURA_PENDIENTE"}

    shift = await _get_active_shift()
    if not shift:
        return {"autorizar": False, "motivo": "SIN_TURNO_ACTIVO"}

    param_row = await database.fetch_one(
        "SELECT valor FROM parametros WHERE codigo = 'tipo_autorizacion' LIMIT 1"
    )
    tipo_aut = str(param_row["valor"]).strip() if param_row and param_row["valor"] is not None else "1"

    if tipo_aut == "2":  # GLOBAL
        if _TAG_GLOBAL_PROMOTOR <= 0:
            return {"autorizar": False, "motivo": "REQUIERE_TAG_GLOBAL"}
        return {
            "autorizar": True,
            "tipo": "FULL",
            "valor": 0,
            "promotor_id": _TAG_GLOBAL_PROMOTOR,
            "motivo": "AUTORIZADO_TAG_GLOBAL",
        }

    if tipo_aut == "3":  # POR CARA
        promotor_cara = _TAG_CARA_PROMOTORES.pop(req.numeroCara, 0)
        if promotor_cara <= 0:
            return {"autorizar": False, "motivo": f"REQUIERE_TAG_CARA_{req.numeroCara}"}
        return {
            "autorizar": True,
            "tipo": "FULL",
            "valor": 0,
            "promotor_id": promotor_cara,
            "motivo": "AUTORIZADO_TAG_CARA",
        }

    # Default '1' = POR JORNADA
    return {
        "autorizar": True,
        "tipo": "FULL",
        "valor": 0,
        "promotor_id": int(shift.get("personas_id") or 0),
        "motivo": "AUTORIZADO_POR_JORNADA",
    }


@router.post("/sale-started")
async def sale_started(req: SaleStartedRequest):
    """Registra el inicio de despacho en ventas_curso para permitir Gestionar Venta en vivo."""
    hose = await _get_hose_info(req.cara, req.manguera)
    shift = await _get_active_shift()

    origen_id = int(hose.get("configuracion_id") or req.cara)
    surtidor = int(hose.get("surtidor") or req.surtidor or 1)
    manguera = int(hose.get("manguera") or req.manguera or 1)
    grado = int(hose.get("grado") or req.grado or 0)
    producto_id = int(hose.get("productos_id") or req.producto_id or 0)
    operario_id = int(req.promotor_id or shift.get("personas_id") or 1)
    jornada_id = int(shift.get("grupo_jornada") or 0) or None

    now = datetime.now()
    atributos = {
        "cara": req.cara,
        "manguera": manguera,
        "grado": grado,
        "surtidor": surtidor,
        "producto": hose.get("producto") or req.producto,
        "precio": float(hose.get("precio") or req.precio or 0),
        "origen": "lazo-express-go",
    }

    async with database.transaction():
        await database.execute("DELETE FROM ventas_curso WHERE cara = :cara", {"cara": req.cara})
        next_id_row = await database.fetch_one("SELECT COALESCE(MAX(id), 0) + 1 AS next_id FROM ventas_curso")
        vc_id = int(next_id_row["next_id"]) if next_id_row else req.cara

        await database.execute(
            """
            INSERT INTO ventas_curso (
                id, tipo_origen_id, origen_id, operario_id, cliente_id,
                surtidor, cara, manguera, grado, productos_id,
                cantidad, importe, total, fecha_inicio, sincronizado,
                jornada_id, atributos
            ) VALUES (
                :id, 1, :origen_id, :operario_id, 222222222222,
                :surtidor, :cara, :manguera, :grado, :productos_id,
                0, 0, 0, :fecha_inicio, 0,
                :jornada_id, CAST(:atributos AS json)
            )
            """,
            {
                "id": vc_id,
                "origen_id": origen_id,
                "operario_id": operario_id,
                "surtidor": surtidor,
                "cara": req.cara,
                "manguera": manguera,
                "grado": grado,
                "productos_id": producto_id,
                "fecha_inicio": now,
                "jornada_id": jornada_id,
                "atributos": json.dumps(atributos, ensure_ascii=False),
            },
        )

    logger.info("[INTERNAL_PUMPS] ventas_curso creada: id=%s cara=%s manguera=%s", vc_id, req.cara, manguera)
    return {"success": True, "ventas_curso_id": vc_id, "cara": req.cara}


@router.post("/sale-finished")
async def sale_finished(req: SaleFinishedRequest):
    """
    Cierra la venta al recibir PEOT/FEOT desde lazo-express-go:
    1. Lee datos previos de ventas_curso (placa, DatosFactura, statusPump).
    2. Inserta ct_movimientos + ct_movimientos_detalles + ct_movimientos_medios_pagos.
    3. Limpia ventas_curso.
    4. Emite broadcast WS 'venta_insertada' hacia Flutter.
    """
    if req.monto <= 0:
        await database.execute("DELETE FROM ventas_curso WHERE cara = :cara", {"cara": req.cara})
        return {"success": True, "skipped": True, "reason": "monto_cero"}

    hose = await _get_hose_info(req.cara, req.manguera)
    shift = await _get_active_shift()

    surtidor = int(hose.get("surtidor") or req.surtidor or 1)
    manguera = int(hose.get("manguera") or req.manguera or 1)
    grado = int(hose.get("grado") or req.grado or 0)
    producto_id = int(hose.get("productos_id") or req.producto_id or 0)
    bodega_id = hose.get("bodegas_id")
    config_id = int(hose.get("configuracion_id") or 0)
    precio = float(req.precio or hose.get("precio") or 0.0)
    volumen = float(req.volumen) if req.volumen > 0 else (round(req.monto / precio, 3) if precio > 0 else 0.0)

    responsable_id = int(req.promotor_id or shift.get("personas_id") or 1)
    responsable_nombre = shift.get("responsable_nombre") or "OPERADOR"
    responsable_ident = shift.get("responsable_identificacion") or ""
    jornada_id = int(shift.get("grupo_jornada") or 0) or None

    now = datetime.now()

    async with database.transaction():
        # 1. Recuperar datos asignados durante el despacho en ventas_curso
        vc_row = await database.fetch_one(
            "SELECT placa, atributos FROM ventas_curso WHERE cara = :cara LIMIT 1",
            {"cara": req.cara},
        )
        vc_placa = ""
        vc_attrs: dict[str, Any] = {}
        if vc_row:
            vc_placa = vc_row["placa"] or ""
            raw_attr = vc_row["atributos"]
            if isinstance(raw_attr, str) and raw_attr:
                try:
                    vc_attrs = json.loads(raw_attr)
                except Exception:
                    vc_attrs = {}
            elif isinstance(raw_attr, dict):
                vc_attrs = dict(raw_attr)

        # 2. Obtener empresa, equipo y consecutivo activo
        emp_row = await database.fetch_one("SELECT id FROM empresas ORDER BY id ASC LIMIT 1")
        empresa_id = int(emp_row["id"]) if emp_row else 1

        eq_row = await database.fetch_one("SELECT id FROM equipos ORDER BY id ASC LIMIT 1")
        equipo_id = int(eq_row["id"]) if eq_row else None

        cons_row = await database.fetch_one(
            """
            SELECT id, prefijo, consecutivo_actual
            FROM ct_consecutivos
            WHERE estado = 'U' AND tipo_documento = '31'
            ORDER BY id DESC
            LIMIT 1
            FOR UPDATE
            """
        )
        if cons_row:
            consecutivo_id = int(cons_row["id"])
            prefijo = cons_row["prefijo"] or "SETT"
            consecutivo_num = int(cons_row["consecutivo_actual"] or 0) + 1
            await database.execute(
                "UPDATE ct_consecutivos SET consecutivo_actual = :val WHERE id = :id",
                {"val": consecutivo_num, "id": consecutivo_id},
            )
        else:
            consecutivo_id = None
            prefijo = "POS"
            max_cons = await database.fetch_one("SELECT COALESCE(MAX(consecutivo), 0) + 1 AS c FROM ct_movimientos")
            consecutivo_num = int(max_cons["c"]) if max_cons else 1

        # 3. Armar atributos compatibles con Flutter / Java
        atributos: dict[str, Any] = {
            "cara": req.cara,
            "manguera": manguera,
            "grado": grado,
            "surtidor": surtidor,
            "islas": "1",
            "tipoVenta": -1,
            "fidelizada": "N",
            "isCredito": False,
            "isElectronica": True,
            "vehiculo_placa": vc_placa or vc_attrs.get("vehiculo_placa", ""),
            "personas_nombre": vc_attrs.get("personas_nombre", "CONSUMIDOR FINAL"),
            "personas_identificacion": vc_attrs.get("personas_identificacion", "222222222222"),
            "responsables_nombre": responsable_nombre,
            "responsables_identificacion": responsable_ident,
            "origen": "lazo-express-go",
        }
        # Preservar DatosFactura / statusPump / cliente si Flutter ya los guardó en ventas_curso
        for k in ("DatosFactura", "cliente", "statusPump", "factura_electronica", "isAppTerpel"):
            if k in vc_attrs:
                atributos[k] = vc_attrs[k]

        status_pump_flag = bool(atributos.get("statusPump", False))

        # 4. Insertar ct_movimientos (estado 'M' = pendiente / visible en Ventas sin resolver e Historial)
        mov_row = await database.fetch_one(
            """
            INSERT INTO ct_movimientos (
                empresas_id, tipo, estado_movimiento, estado, fecha,
                consecutivo, responsables_id, personas_id,
                costo_total, venta_total, impuesto_total, descuento_total,
                sincronizado, equipos_id, atributos, impreso, uso_dolar,
                jornadas_id, prefijo, tipo_negocio, status_pump,
                pendiente_impresion, placa_vehiculo, consecutivo_id
            ) VALUES (
                :empresas_id, '017', '017000', 'M', :fecha,
                :consecutivo, :responsables_id, 222222222222,
                0, :venta_total, 0, 0,
                '0', :equipos_id, CAST(:atributos AS json), 'N', 0,
                :jornadas_id, :prefijo, 1, :status_pump,
                true, :placa_vehiculo, :consecutivo_id
            )
            RETURNING id
            """,
            {
                "empresas_id": empresa_id,
                "fecha": now,
                "consecutivo": consecutivo_num,
                "responsables_id": responsable_id,
                "venta_total": req.monto,
                "equipos_id": equipo_id,
                "atributos": json.dumps(atributos, ensure_ascii=False),
                "jornadas_id": jornada_id,
                "prefijo": prefijo,
                "status_pump": status_pump_flag,
                "placa_vehiculo": atributos["vehiculo_placa"] or None,
                "consecutivo_id": consecutivo_id,
            },
        )
        movimiento_id = int(mov_row["id"])

        # 5. Insertar detalle de combustible
        det_attrs = {"identificadorOrigen": config_id, "origen": "lazo-express-go"}
        await database.execute(
            """
            INSERT INTO ct_movimientos_detalles (
                movimientos_id, bodegas_id, cantidad, costo_producto, precio,
                descuento_calculado, fecha, sincronizado, sub_total,
                unidades_id, productos_id, atributos
            ) VALUES (
                :movimientos_id, :bodegas_id, :cantidad, 0, :precio,
                0, :fecha, '0', :sub_total,
                1, :productos_id, CAST(:atributos AS json)
            )
            """,
            {
                "movimientos_id": movimiento_id,
                "bodegas_id": bodega_id,
                "cantidad": volumen,
                "precio": precio,
                "fecha": now,
                "sub_total": req.monto,
                "productos_id": producto_id or None,
                "atributos": json.dumps(det_attrs),
            },
        )

        # 6. Insertar medio de pago por defecto (Efectivo = 1)
        await database.execute(
            """
            INSERT INTO ct_movimientos_medios_pagos (
                ct_medios_pagos_id, ct_movimientos_id,
                valor_recibido, valor_cambio, valor_total,
                numero_comprobante, moneda_local, trm
            ) VALUES (
                1, :movimientos_id,
                :valor_total, 0, :valor_total,
                '', 'S', 0
            )
            """,
            {
                "movimientos_id": movimiento_id,
                "valor_total": req.monto,
            },
        )

        # 7. Limpiar ventas_curso
        await database.execute("DELETE FROM ventas_curso WHERE cara = :cara", {"cara": req.cara})

    # 8. Notificar en tiempo real a Flutter por WebSocket
    await notification_hub.broadcast(
        {
            "type": "venta_insertada",
            "severity": "success",
            "title": f"Venta registrada • Cara {req.cara}",
            "message": f"Mov #{movimiento_id} • ${req.monto:,.0f} ({volumen:.3f} GL)",
            "cara": req.cara,
            "movimiento_id": movimiento_id,
            "consecutivo": consecutivo_num,
            "prefijo": prefijo,
            "monto": req.monto,
            "volumen": volumen,
        }
    )

    logger.info(
        "[INTERNAL_PUMPS] Venta guardada: movimiento_id=%s cara=%s monto=%s vol=%s",
        movimiento_id,
        req.cara,
        req.monto,
        volumen,
    )
    return {
        "success": True,
        "movimiento_id": movimiento_id,
        "consecutivo": consecutivo_num,
        "prefijo": prefijo,
    }
