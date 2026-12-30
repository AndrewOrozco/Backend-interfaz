"""
Router interno para integración limpia con lazo-express-go (Arquitectura Hexagonal).
Go maneja hardware/protocolo Gilbarco; Python es el único dueño de PostgreSQL.

Endpoints:
  - POST /internal/pumps/authorize-check : Valida jornada/turno y decide autorización en 70-call
  - POST /internal/pumps/sale-started    : Inserta fila en ventas_curso al iniciar despacho (103)
  - POST /internal/pumps/sale-finished   : Cierra ventas_curso, inserta ct_movimientos y notifica WS
"""
from __future__ import annotations

import asyncio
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


def _parse_json(raw: Any) -> dict[str, Any]:
    if not raw:
        return {}
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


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
_LAST_BLOCK_NOTIF: dict[int, float] = {}


async def _notificar_bloqueo_cara(cara: int, codigo: str, titulo: str, detalle: str) -> None:
    """Emite alerta en tiempo real a Flutter (con anti-spam de 4s por cara) cuando un despacho es bloqueado."""
    import time as _time
    ahora = _time.monotonic()
    if ahora - _LAST_BLOCK_NOTIF.get(cara, 0.0) < 4.0:
        return
    _LAST_BLOCK_NOTIF[cara] = ahora
    try:
        await notification_hub.broadcast(
            {
                "type": "pump_blocked",
                "severity": "error",
                "title": titulo,
                "message": detalle,
                "cara": cara,
                "motivo_codigo": codigo,
                "motivo_detalle": detalle,
            }
        )
    except Exception:
        pass


async def _verificar_turno_vencido(shift: dict[str, Any]) -> Optional[str]:
    """
    Si existe parámetro de duración máxima de turno (HORAS_MAX_TURNO / TIEMPO_MAXIMO_TURNO),
    verifica si la jornada activa excedió el límite sin cerrarse.
    """
    try:
        param = await database.fetch_one(
            """
            SELECT valor FROM parametros
            WHERE UPPER(codigo) IN ('HORAS_MAX_TURNO', 'TIEMPO_MAXIMO_TURNO', 'HORAS_BLOQUEO_TURNO')
            LIMIT 1
            """
        )
        if not param or not param["valor"]:
            return None
        max_horas = float(str(param["valor"]).strip())
        if max_horas <= 0:
            return None
        fecha_ini = shift.get("fecha_inicial")
        if fecha_ini is None:
            return None
        if isinstance(fecha_ini, str):
            fecha_ini = datetime.fromisoformat(fecha_ini)
        horas_abierto = (datetime.now() - fecha_ini.replace(tzinfo=None)).total_seconds() / 3600.0
        if horas_abierto >= max_horas:
            return f"Turno sin cerrar ({horas_abierto:.1f} h > límite {max_horas:.0f} h). Cierre e inicie turno."
    except Exception:
        pass
    return None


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
        await _notificar_bloqueo_cara(
            req.numeroCara,
            "CARA_NO_CONFIGURADA",
            f"Cara {req.numeroCara} no configurada",
            "Verifique la configuración de mangueras del surtidor",
        )
        return {"autorizar": False, "motivo": "CARA_NO_CONFIGURADA"}

    if hose.get("salto_lectura") in ("S", "1", True):
        motivo_salto = (hose.get("motivo_bloqueo") or "").strip() or "Salto de lectura pendiente por corregir"
        await _notificar_bloqueo_cara(
            req.numeroCara,
            "SALTO_DE_LECTURA_PENDIENTE",
            f"Surtidor bloqueado • Cara {req.numeroCara}",
            motivo_salto,
        )
        return {"autorizar": False, "motivo": f"SALTO_DE_LECTURA_PENDIENTE: {motivo_salto}"}

    if hose.get("bloqueo") in ("S", "1", True):
        motivo_bloq = (hose.get("motivo_bloqueo") or "").strip() or "Manguera bloqueada manualmente"
        await _notificar_bloqueo_cara(
            req.numeroCara,
            "MANGUERA_BLOQUEADA",
            f"Surtidor bloqueado • Cara {req.numeroCara}",
            motivo_bloq,
        )
        return {"autorizar": False, "motivo": f"MANGUERA_BLOQUEADA: {motivo_bloq}"}

    shift = await _get_active_shift()
    if not shift:
        await _notificar_bloqueo_cara(
            req.numeroCara,
            "SIN_TURNO_ACTIVO",
            f"Sin turno activo • Cara {req.numeroCara}",
            "Debe iniciar un turno para autorizar el despacho",
        )
        return {"autorizar": False, "motivo": "SIN_TURNO_ACTIVO"}

    motivo_turno_vencido = await _verificar_turno_vencido(shift)
    if motivo_turno_vencido:
        await _notificar_bloqueo_cara(
            req.numeroCara,
            "TURNO_VENCIDO_SIN_CERRAR",
            f"Surtidor bloqueado • Cara {req.numeroCara}",
            motivo_turno_vencido,
        )
        return {"autorizar": False, "motivo": f"TURNO_VENCIDO_SIN_CERRAR: {motivo_turno_vencido}"}

    # 0. Si hay una autorización especial activa en `transacciones` para esta cara
    # (1=Predeterminado, 2=Calibración, 3=Consumo Propio), aplicar su límite máximo (MONTO o VOLUMEN)
    tx_row = await database.fetch_one(
        """
        SELECT id, monto_maximo, cantidad_maxima, promotor_id, trama
        FROM transacciones
        WHERE cara = :cara AND estado = 'A'
        ORDER BY id DESC
        LIMIT 1
        """,
        {"cara": req.numeroCara},
    )
    if tx_row:
        monto_max = float(tx_row["monto_maximo"] or 0)
        vol_max = float(tx_row["cantidad_maxima"] or 0)
        tx_trama = _parse_json(tx_row["trama"])
        tipo_venta_tx = int(tx_trama.get("tipoVenta") or 1)
        if monto_max > 0:
            preset_tipo, preset_valor = "MONTO", monto_max
        elif vol_max > 0:
            preset_tipo, preset_valor = "VOLUMEN", vol_max
        else:
            preset_tipo, preset_valor = "FULL", 0
        motivo_tx = "CONSUMO_PROPIO" if tipo_venta_tx == 3 else "PREDETERMINADO"
        return {
            "autorizar": True,
            "tipo": preset_tipo,
            "valor": preset_valor,
            "promotor_id": int(tx_row["promotor_id"] or shift.get("personas_id") or 0),
            "motivo": f"AUTORIZADO_{motivo_tx}",
        }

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
            WHERE estado = 'U' AND tipo_documento IN ('031', '31')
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

        # 2b. Verificar si existía una autorización especial activa (Predeterminado=1 / Consumo Propio=3)
        tx_row = await database.fetch_one(
            """
            SELECT id, codigo, monto_maximo, cantidad_maxima, promotor_id, trama
            FROM transacciones
            WHERE cara = :cara AND estado = 'A'
            ORDER BY id DESC
            LIMIT 1
            """,
            {"cara": req.cara},
        )
        es_consumo_propio = False
        tipo_venta_final = -1
        tx_placa = ""
        tx_obs = ""
        voucher_final = ""
        if tx_row:
            tx_trama = _parse_json(tx_row["trama"])
            tipo_venta_final = int(tx_trama.get("tipoVenta") or -1)
            tx_placa = str(tx_trama.get("placa") or "")
            tx_obs = str(tx_trama.get("observacion") or "")
            if tipo_venta_final == 3:
                es_consumo_propio = True
            elif tipo_venta_final == 1:
                # Predeterminado: guarda el UUID de `transacciones.codigo` como voucher (numero_comprobante)
                voucher_final = str(tx_row["codigo"] or "").upper()
            # Marcar TODAS las autorizaciones activas de esa cara como procesadas para no afectar la siguiente venta
            await database.execute(
                "UPDATE transacciones SET estado = 'P' WHERE cara = :cara AND estado = 'A'",
                {"cara": req.cara},
            )

        # En Consumo Propio: valor contable = $0 y medio de pago fijo CONSUMO PROPIO (20001), no editable
        venta_total_final = 0.0 if es_consumo_propio else float(req.monto)
        medio_pago_id_final = 20001 if es_consumo_propio else 1

        # 3. Armar atributos compatibles con Flutter / Java
        atributos: dict[str, Any] = {
            "cara": req.cara,
            "manguera": manguera,
            "grado": grado,
            "surtidor": surtidor,
            "islas": "1",
            "tipoVenta": tipo_venta_final,
            "es_consumo_propio": es_consumo_propio,
            "medio_pago_editable": not es_consumo_propio,
            "fidelizada": "N",
            "isCredito": False,
            "isElectronica": not es_consumo_propio,
            "vehiculo_placa": tx_placa or vc_placa or vc_attrs.get("vehiculo_placa", ""),
            "personas_nombre": "CONSUMO PROPIO EDS" if es_consumo_propio else vc_attrs.get("personas_nombre", "CONSUMIDOR FINAL"),
            "personas_identificacion": vc_attrs.get("personas_identificacion", "222222222222"),
            "responsables_nombre": responsable_nombre,
            "responsables_identificacion": responsable_ident,
            "origen": "lazo-express-go",
        }
        if es_consumo_propio:
            atributos["valor_referencia_surtidor"] = float(req.monto)
            if tx_obs:
                atributos["observacion"] = tx_obs
        elif voucher_final:
            atributos["voucher"] = voucher_final
            atributos["codigo_predeterminado"] = voucher_final
        # Preservar DatosFactura / statusPump / cliente / flags especiales si Flutter ya los guardó en ventas_curso
        for k in ("DatosFactura", "cliente", "statusPump", "factura_electronica", "isAppTerpel", "gopass_v2", "datafono"):
            if k in vc_attrs:
                atributos[k] = vc_attrs[k]

        # Garantizar objeto `cliente` estándar para ms-pos-print-ticket (evita error al imprimir)
        if not isinstance(atributos.get("cliente"), dict):
            fe_cli = atributos.get("factura_electronica") if isinstance(atributos.get("factura_electronica"), dict) else {}
            doc_cli = str(fe_cli.get("numeroDocumento") or atributos.get("personas_identificacion") or "222222222222")
            nom_cli = str(fe_cli.get("nombreRazonSocial") or atributos.get("personas_nombre") or "CONSUMIDOR FINAL")
            atributos["cliente"] = {
                "tipoDocumento": int(fe_cli.get("tipoDocumento") or 13),
                "identificacion_cliente": int(fe_cli.get("identificacion_cliente") or 13),
                "descripcionTipoDocumento": "Cédula de ciudadanía",
                "numeroDocumento": doc_cli,
                "documentoCliente": doc_cli,
                "nombreComercial": nom_cli,
                "nombreRazonSocial": nom_cli,
                "identificadorTipoPersona": 1,
                "regimenFiscal": 48,
                "tipoResponsabilidad": "R-99-PN",
                "correoElectronico": str(fe_cli.get("correoElectronico") or ""),
                "direccion": str(fe_cli.get("direccion") or ""),
                "telefono": str(fe_cli.get("telefono") or ""),
            }

        status_pump_flag = True if es_consumo_propio else bool(atributos.get("statusPump", False))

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
                "venta_total": venta_total_final,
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

        # 5. Insertar detalle de combustible (conserva volumen real despachado para inventario)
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
                "precio": 0.0 if es_consumo_propio else precio,
                "fecha": now,
                "sub_total": venta_total_final,
                "productos_id": producto_id or None,
                "atributos": json.dumps(det_attrs),
            },
        )

        # 6. Insertar medio de pago (20001 = CONSUMO PROPIO en $0 si es consumo propio; 1 = EFECTIVO si es normal/predeterminado)
        await database.execute(
            """
            INSERT INTO ct_movimientos_medios_pagos (
                ct_medios_pagos_id, ct_movimientos_id,
                valor_recibido, valor_cambio, valor_total,
                numero_comprobante, moneda_local, trm
            ) VALUES (
                :medio_pago_id, :movimientos_id,
                :valor_total, 0, :valor_total,
                :voucher, 'S', 0
            )
            """,
            {
                "medio_pago_id": medio_pago_id_final,
                "movimientos_id": movimiento_id,
                "valor_total": venta_total_final,
                "voucher": voucher_final,
            },
        )

        # 6b. Registrar en ct_movimientos_cliente:
        # sincronizado = 2 (resuelta) si ya fue gestionada en pista y NO está en contingencia ni esperando DATÁFONO,
        # sincronizado = 3 (pendiente FE/cliente/datáfono) si aún falta asignar datos o confirmar cobro.
        fe_data = atributos.get("DatosFactura") or atributos.get("factura_electronica") or {}
        if not isinstance(fe_data, dict):
            fe_data = {}
        medio_desc_upper = str(
            fe_data.get("medio_pago_descripcion")
            or atributos.get("medio_pago_descripcion")
            or ""
        ).upper()
        try:
            medio_fe_id = int(fe_data.get("medio_pago") or 0)
        except Exception:
            medio_fe_id = 0
        es_datafono_pendiente = bool(
            atributos.get("datafono")
            or medio_pago_id_final == 155
            or medio_fe_id == 155
            or "DATAFONO" in medio_desc_upper
        )
        en_contingencia = bool(fe_data.get("pendiente_reconsulta_cliente", False))
        ya_gestionada = (
            bool(status_pump_flag or atributos.get("DatosFactura"))
            and not en_contingencia
            and not es_datafono_pendiente
        )
        sincronizado_cliente = 2 if ya_gestionada else 3

        await database.execute(
            """
            INSERT INTO ct_movimientos_cliente (
                id_venta, id_movimiento, id_jornada, fecha_movimiento,
                ano, mes, dia, sincronizado,
                tipo_documento, numero_documento, nombre_razon_social,
                fecha_actualizacion_cliente, tipo_negocio
            ) VALUES (
                NULL, :id_movimiento, :id_jornada, :fecha,
                :ano, :mes, :dia, :sincronizado,
                13, :num_doc, :nombre_cliente,
                :fecha, 1
            )
            """,
            {
                "id_movimiento": movimiento_id,
                "id_jornada": jornada_id,
                "fecha": now,
                "ano": now.year,
                "mes": now.month,
                "dia": now.day,
                "sincronizado": sincronizado_cliente,
                "num_doc": str(fe_data.get("numeroDocumento") or atributos.get("personas_identificacion") or "222222222222"),
                "nombre_cliente": str(fe_data.get("nombreRazonSocial") or atributos.get("personas_nombre") or "CONSUMIDOR FINAL"),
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
        "[INTERNAL_PUMPS] Venta guardada: movimiento_id=%s cara=%s monto=%s vol=%s ya_gestionada=%s",
        movimiento_id,
        req.cara,
        req.monto,
        volumen,
        ya_gestionada,
    )

    # 9. Si la venta YA fue totalmente gestionada en pista (y no es consumo propio, orquestador ni DATÁFONO),
    # emitir FE en 7011 (CUFE + QR) e imprimir automáticamente en segundo plano.
    # Si el medio de pago es DATÁFONO (155), se retiene el envío de FE hasta que el datáfono apruebe el cobro.
    es_orquestador = bool(
        atributos.get("isAppTerpel", False)
        or atributos.get("gopass_v2")
        or medio_pago_id_final in (106, 20004)
    )

    if es_datafono_pendiente:
        logger.info(
            "[AUTO-FE] Mov=%s diferido: esperando confirmación de pago en DATÁFONO (cara=%s)",
            movimiento_id,
            req.cara,
        )
    elif ya_gestionada and not es_consumo_propio and not es_orquestador:
        asyncio.create_task(
            _procesar_fe_e_impresion_automatica(
                movimiento_id=movimiento_id,
                cara=req.cara,
                atributos=dict(atributos),
            )
        )

    return {
        "success": True,
        "movimiento_id": movimiento_id,
        "consecutivo": consecutivo_num,
        "prefijo": prefijo,
    }


async def _debe_imprimir_automaticamente() -> bool:
    """Consulta en parametros si IMPRIMIR_VENTA_FINALIZADA está habilitado (default True)."""
    try:
        row = await database.fetch_one(
            """
            SELECT valor FROM parametros
            WHERE UPPER(codigo) IN ('IMPRIMIR_VENTA_FINALIZADA', 'IMPRESION_FACTURA_AUTOMATICA')
            LIMIT 1
            """
        )
        if row and row["valor"] is not None:
            val = str(row["valor"]).strip().upper()
            return val not in ("N", "NO", "FALSE", "0")
    except Exception:
        pass
    return True


async def _procesar_fe_e_impresion_automatica(
    movimiento_id: int,
    cara: int,
    atributos: dict[str, Any],
) -> None:
    """
    Flujo automático para ventas ya gestionadas al colgar la manguera:
    1) Envía a 7011 para obtener CUFE y QR oficial.
    2) Si la estación tiene impresión automática activa, dispara POST :8001/print-ticket/sales.
    3) Actualiza estado de impresión y notifica a Flutter por WebSocket.
    """
    try:
        from app.routers.ventas import _build_payload_fe_from_atributos
        from app.url_global import get_host_from_db, ServiciosTerpel
        from backend_fe_7011.fe_flow import enviar_a_7011_y_opcionalmente_imprimir
        from backend_fe_7011.fe_7011_client import FE7011Client

        imprimir_auto = await _debe_imprimir_automaticamente()
        payload_fe = await _build_payload_fe_from_atributos(movimiento_id, atributos)
        if not payload_fe:
            logger.warning(
                "[AUTO-FE] No se pudo construir payload FE para mov=%s", movimiento_id
            )
            return

        host = await get_host_from_db(database)
        base_url = ServiciosTerpel.url_base_7011(host)
        fe_client = FE7011Client(base_url=base_url)

        logger.info(
            "[AUTO-FE] Emitiendo FE + impresión automática (imprimir=%s) mov=%s cara=%s",
            imprimir_auto,
            movimiento_id,
            cara,
        )
        result = await asyncio.to_thread(
            enviar_a_7011_y_opcionalmente_imprimir,
            payload_fe,
            imprimir_despues=imprimir_auto,
            identificador_movimiento=movimiento_id,
            tipo_reporte="FACTURA-ELECTRONICA",
            fe_client=fe_client,
        )

        impresion_ok = bool(result.get("impresion_enviada", False))
        error_7011 = result.get("error_7011")
        print(
            f"[AUTO-FE] Resultado mov={movimiento_id}: "
            f"impresion_ok={impresion_ok}, error_7011={error_7011}, "
            f"response_7011={result.get('response_7011')}"
        )

        if impresion_ok:
            try:
                await database.execute(
                    """
                    UPDATE ct_movimientos
                    SET impreso = 'S', pendiente_impresion = false
                    WHERE id = :mid
                    """,
                    {"mid": movimiento_id},
                )
            except Exception as upd_err:
                logger.warning("[AUTO-FE] Error marcando impreso='S': %s", upd_err)

        await notification_hub.broadcast(
            {
                "type": "fe_ok" if not error_7011 else "fe_warning",
                "severity": "success" if not error_7011 else "warning",
                "title": (
                    f"Factura emitida e impresa • Cara {cara}"
                    if (not error_7011 and impresion_ok)
                    else (
                        f"Factura emitida • Cara {cara}"
                        if not error_7011
                        else f"FE en cola de reintento • Cara {cara}"
                    )
                ),
                "message": (
                    f"Mov #{movimiento_id} con CUFE y QR enviado a impresora"
                    if (not error_7011 and impresion_ok)
                    else (
                        f"Mov #{movimiento_id} emitida ante DIAN"
                        if not error_7011
                        else f"Mov #{movimiento_id}: {error_7011}"
                    )
                ),
                "cara": cara,
                "movimiento_id": movimiento_id,
            }
        )
    except Exception as exc:
        logger.exception(
            "[AUTO-FE] Error en flujo automático FE/impresión mov=%s: %s",
            movimiento_id,
            exc,
        )
