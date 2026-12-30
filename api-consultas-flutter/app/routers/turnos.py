"""
Router para Gestión de Turnos (Jornadas)
=========================================
Orquesta el inicio y cierre de turnos de promotores:
- Puerto 8019: Lectura de totalizadores de surtidores (aperturaTurno)
- Puerto 8010: Registro de jornadas (api/jornada/iniciar, api/jornada/finalizar)
- Base de datos: jornadas, personas, equipos, surtidores_core

Flujo inicio de turno:
1. Flutter obtiene surtidores disponibles
2. Python lee totalizadores de cada surtidor vía 8019
3. Core Gilbarco envía lectura RFID al backend (reutiliza /rumbo/api/identificadorPromotor)
4. Flutter valida promotor y envía saldo
5. Python registra jornada en LazoExpress 8010
"""
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional, List
import json
import httpx
from datetime import datetime

from app.database import database
from app.config import settings
from app.ws_notifications import notification_hub

router = APIRouter()

LAZO_HOST = getattr(settings, 'LAZO_HOST', 'localhost')

# Headers que usa Java para llamar al servicio de totalizadores (8019)
TOTALIZADOR_HEADERS = {
    "content-Type": "application/json",
    "authorization": "123344",
    "fecha": "2020-09-09T11:46:35-05:00",
    "aplicacion": "LAZO_EXPRESS_MANAGER",
    "identificadorDispositivo": "localhost",
    "uuid": "ef115004-39bd-4c51-945c-5ce4eb0c23c9",
    "password": "12345",
    "versioncode": "1",
    "versionapp": "1.0.0",
}


# ============================================================
# SCHEMAS
# ============================================================

class TotalizadorRequest(BaseModel):
    surtidor: int
    host: str

class ValidarPromotorRequest(BaseModel):
    identificacion: str
    pin: Optional[str] = None

class IniciarTurnoRequest(BaseModel):
    personas_id: int
    saldo: int = 0
    surtidores: List[int] = []
    totalizadores: Optional[list] = None
    es_principal: bool = True


class PersonaCierreRequest(BaseModel):
    personas_id: int
    identificadorJornada: Optional[int] = None
    grupo_jornada: Optional[int] = None


class FinalizarTurnoRequest(BaseModel):
    personas: List[PersonaCierreRequest]
    totalizadoresFinales: Optional[list] = None
    es_principal: bool = False


# ============================================================
# ENDPOINTS
# ============================================================

@router.get("/surtidores-estacion")
async def obtener_surtidores_estacion():
    """
    Obtener surtidores de la estación con host e info de isla.
    Java: ObtenerInfoSurtidoresEstacionUseCase → surtidores_core
    """
    try:
        sql = """
            SELECT 
                host, 
                isla, 
                equipos_id, 
                COALESCE(atributos::json->>'surtidores', '[]') as surtidores
            FROM surtidores_core
        """
        rows = await database.fetch_all(sql)

        resultado = []
        for row in rows:
            host = str(row["host"]).strip()
            isla = row["isla"]
            equipos_id = row["equipos_id"]
            surtidores_json = row["surtidores"]

            try:
                surtidores_list = json.loads(surtidores_json) if isinstance(surtidores_json, str) else surtidores_json
            except Exception:
                surtidores_list = []

            for s in surtidores_list:
                resultado.append({
                    "surtidor": int(s),
                    "host": host,
                    "isla": isla,
                    "equipos_id": equipos_id,
                })

        print(f"[TURNOS] Surtidores estación: {len(resultado)} encontrados")
        return {"surtidores": resultado}

    except Exception as e:
        print(f"[TURNOS] Error obteniendo surtidores: {e}")
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")


@router.post("/totalizadores")
async def obtener_totalizadores(req: TotalizadorRequest):
    """
    Leer totalizadores de un surtidor vía puerto 8019.
    Java: ControllerSync.lecturasSurtidor() → POST http://{host}:8019/api/aperturaTurno
    """
    url = f"http://{req.host}:8019/api/aperturaTurno"
    body = {"surtidor": req.surtidor, "turno": 0}

    print(f"[TURNOS] Leyendo totalizadores surtidor {req.surtidor} en {url}")

    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.post(
                url,
                json=body,
                headers=TOTALIZADOR_HEADERS,
            )

        if response.status_code == 406:
            return {"exito": False, "mensaje": "Surtidor ocupado", "data": []}

        if response.status_code != 200:
            return {
                "exito": False,
                "mensaje": f"Error del servicio: HTTP {response.status_code}",
                "data": [],
            }

        data = response.json()
        print(f"[TURNOS] Totalizadores surtidor {req.surtidor}: {json.dumps(data, indent=2)[:500]}")

        mensaje_raw = data.get("mensajeError", "Error desconocido")
        if isinstance(mensaje_raw, str):
            # Arreglar Mojibake clásico (utf-8 parseado como windows-1252/latin1) enviado por Java
            mensaje_raw = mensaje_raw.replace("informaciÃ³n", "información")
            mensaje_raw = mensaje_raw.replace("comunicaciÃ³n", "comunicación")
            mensaje_raw = mensaje_raw.replace("Ã³", "ó").replace("Ã¡", "á").replace("Ã©", "é").replace("Ã­", "í").replace("Ãº", "ú").replace("Ã±", "ñ")

        if "codigoError" in data:
            return {
                "exito": False,
                "mensaje": mensaje_raw,
                "codigo_error": data.get("codigoError"),
                "data": [],
            }

        totalizadores = data.get("data", [])
        return {"exito": True, "data": totalizadores}

    except httpx.ConnectError:
        msg = f"No se pudo conectar al servicio de totalizadores en {url}"
        print(f"[TURNOS] {msg}")
        return {"exito": False, "mensaje": msg, "data": []}
    except Exception as e:
        print(f"[TURNOS] Error leyendo totalizadores: {e}")
        return {"exito": False, "mensaje": str(e), "data": []}


@router.post("/validar-promotor")
async def validar_promotor(req: ValidarPromotorRequest):
    """
    Validar un promotor por su identificación y PIN opcional.
    Java: FindPersonaUseCase.execute(user, password, fromRFID)
    """
    try:
        sql = """
            SELECT 
                p.id,
                p.nombre,
                p.identificacion,
                p.pin
            FROM personas p
            WHERE p.identificacion = :ident
            LIMIT 1
        """
        row = await database.fetch_one(sql, values={"ident": req.identificacion})

        if not row:
            return {"exito": False, "mensaje": "Promotor no encontrado"}

        # Si se proporcionó PIN, validarlo
        if req.pin is not None and req.pin != "":
            pin_bd = row["pin"]
            if pin_bd and str(pin_bd) != str(req.pin):
                return {"exito": False, "mensaje": "PIN incorrecto"}

        return {
            "exito": True,
            "promotor": {
                "id": int(row["id"]),
                "nombre": row["nombre"],
                "identificacion": row["identificacion"],
                "pin": row["pin"],
            },
        }

    except Exception as e:
        print(f"[TURNOS] Error validando promotor: {e}")
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")


@router.post("/iniciar")
async def iniciar_turno(req: IniciarTurnoRequest):
    """
    Iniciar turno (jornada) de un promotor directamente en PostgreSQL
    (sin depender del viejo LazoExpress Node 8010).
    """
    try:
        equipo_row = await database.fetch_one("SELECT id FROM equipos LIMIT 1")
        equipos_id = int(equipo_row["id"]) if equipo_row else 1

        # Verificar si este promotor ya tiene un turno activo
        jornada_existente = await database.fetch_one(
            "SELECT grupo_jornada FROM jornadas WHERE fecha_fin IS NULL AND personas_id = :pid LIMIT 1",
            values={"pid": req.personas_id},
        )
        if jornada_existente:
            return {"exito": False, "mensaje": "Este promotor ya tiene un turno activo"}

        # Si ya existe otro turno abierto en la estación, hereda el mismo grupo_jornada
        turno_activo = await database.fetch_one(
            "SELECT grupo_jornada FROM jornadas WHERE fecha_fin IS NULL ORDER BY id ASC LIMIT 1"
        )
        es_principal = turno_activo is None

        now = datetime.now()
        if turno_activo and turno_activo["grupo_jornada"]:
            grupo_jornada = int(turno_activo["grupo_jornada"])
        else:
            # Formato oficial Terpel: YYMMDD0101 (si ya hubo turno hoy, incrementa +1)
            base_hoy = int(now.strftime("%y%m%d") + "0101")
            max_hoy = await database.fetch_one(
                "SELECT MAX(grupo_jornada) AS m FROM jornadas WHERE grupo_jornada >= :b AND grupo_jornada < :b_end",
                values={"b": base_hoy, "b_end": base_hoy + 99},
            )
            if max_hoy and max_hoy["m"]:
                grupo_jornada = int(max_hoy["m"]) + 1
            else:
                grupo_jornada = base_hoy

        atributos = {
            "saldo": req.saldo,
            "totalizadoresIniciales": req.totalizadores if (es_principal and req.totalizadores) else None,
            "surtidores": req.surtidores or [],
            "origen": "api-consultas-flutter",
        }

        async with database.transaction():
            # `jornadas` tiene restricción UNIQUE(personas_id) (`jornadas_ak_1`):
            # eliminar cualquier jornada ya cerrada (`fecha_fin IS NOT NULL`) de este promotor
            await database.execute(
                "DELETE FROM jornadas WHERE personas_id = :pid AND fecha_fin IS NOT NULL",
                values={"pid": req.personas_id},
            )
            next_row = await database.fetch_one("SELECT COALESCE(MAX(id), 0) + 1 AS next_id FROM jornadas")
            next_id = int(next_row["next_id"]) if next_row else 1
            await database.execute(
                """
                INSERT INTO jornadas (
                    id, personas_id, fecha_inicio, fecha_fin, sincronizado,
                    grupo_jornada, saldo, equipos_id, atributos
                ) VALUES (
                    :id, :personas_id, :fecha_inicio, NULL, 0,
                    :grupo_jornada, :saldo, :equipos_id, CAST(:atributos AS json)
                )
                """,
                values={
                    "id": next_id,
                    "personas_id": req.personas_id,
                    "fecha_inicio": now,
                    "grupo_jornada": grupo_jornada,
                    "saldo": req.saldo,
                    "equipos_id": equipos_id,
                    "atributos": json.dumps(atributos, default=str),
                },
            )

        prom_row = await database.fetch_one(
            "SELECT nombre FROM personas WHERE id = :pid LIMIT 1",
            values={"pid": req.personas_id},
        )
        prom_nombre = str(prom_row["nombre"]) if prom_row and prom_row["nombre"] else f"Promotor #{req.personas_id}"

        await notification_hub.broadcast({
            "type": "turno_iniciado",
            "severity": "success",
            "title": "Turno iniciado",
            "message": f"{prom_nombre} • Jornada {grupo_jornada}",
            "grupo_jornada": grupo_jornada,
            "personas_id": req.personas_id,
        })

        print(f"[TURNOS] Turno iniciado OK en PostgreSQL. persona={req.personas_id}, grupo_jornada={grupo_jornada}")
        return {
            "exito": True,
            "grupo_jornada": grupo_jornada,
            "mensaje": "Turno iniciado correctamente",
        }

    except Exception as e:
        import traceback
        traceback.print_exc()
        print(f"[TURNOS] Error iniciando turno: {e}")
        return {"exito": False, "mensaje": str(e)}


@router.get("/activos")
async def obtener_turnos_activos():
    """
    Obtener todos los turnos (jornadas) activos con info del promotor.
    """
    try:
        sql = """
            SELECT 
                j.id as jornada_id,
                j.grupo_jornada,
                j.personas_id,
                j.fecha_inicio,
                j.atributos,
                p.nombre as promotor_nombre,
                p.identificacion as promotor_identificacion
            FROM jornadas j
            INNER JOIN personas p ON p.id = j.personas_id
            WHERE j.fecha_fin IS NULL
            ORDER BY j.fecha_inicio DESC
        """
        rows = await database.fetch_all(sql)

        turnos = []
        for row in rows:
            atributos = row["atributos"]
            saldo = 0
            if atributos:
                try:
                    attr_dict = json.loads(atributos) if isinstance(atributos, str) else atributos
                    saldo = attr_dict.get("saldo", 0)
                except Exception:
                    pass

            turnos.append({
                "jornada_id": row["jornada_id"],
                "grupo_jornada": row["grupo_jornada"],
                "personas_id": row["personas_id"],
                "fecha_inicio": str(row["fecha_inicio"]) if row["fecha_inicio"] else None,
                "promotor_nombre": row["promotor_nombre"],
                "promotor_identificacion": row["promotor_identificacion"],
                "saldo": saldo,
            })

        print(f"[TURNOS] Turnos activos: {len(turnos)}")
        return {"turnos": turnos, "total": len(turnos)}

    except Exception as e:
        print(f"[TURNOS] Error obteniendo turnos activos: {e}")
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")


@router.put("/finalizar")
async def finalizar_turno(req: FinalizarTurnoRequest):
    """
    Finalizar turno (jornada) de uno o varios promotores directamente en PostgreSQL
    (sin depender del viejo LazoExpress Node 8010).
    """
    try:
        now = datetime.now()
        principal_row = await database.fetch_one(
            "SELECT personas_id FROM jornadas WHERE fecha_fin IS NULL ORDER BY fecha_inicio ASC LIMIT 1"
        )
        principal_id = int(principal_row["personas_id"]) if principal_row else None

        # Si req.personas viene vacío, cerrar todas las jornadas activas
        if req.personas:
            pids = [p.personas_id for p in req.personas]
        else:
            activos = await database.fetch_all("SELECT personas_id FROM jornadas WHERE fecha_fin IS NULL")
            pids = [int(r["personas_id"]) for r in activos]

        if not pids:
            return {"exito": False, "mensaje": "No se encontraron turnos activos para cerrar"}

        cerrados = []
        grupo_cerrado = None

        async with database.transaction():
            for pid in pids:
                jornada_row = await database.fetch_one(
                    """SELECT id, grupo_jornada, personas_id, atributos
                       FROM jornadas
                       WHERE personas_id = :pid AND fecha_fin IS NULL
                       ORDER BY id DESC
                       LIMIT 1""",
                    values={"pid": pid},
                )
                if not jornada_row:
                    continue

                jornada_pk = int(jornada_row["id"])
                grupo_j = int(jornada_row["grupo_jornada"]) if jornada_row["grupo_jornada"] else 0
                grupo_cerrado = grupo_j or grupo_cerrado

                # Calcular total vendido por este promotor en la jornada
                tot_row = await database.fetch_one(
                    """SELECT COALESCE(SUM(venta_total), 0) AS total
                       FROM ct_movimientos
                       WHERE jornadas_id = :jid AND responsables_id = :pid AND tipo IN ('017', '009')""",
                    values={"jid": grupo_j, "pid": pid},
                )
                venta_total = float(tot_row["total"] or 0) if tot_row else 0.0

                attrs = {}
                raw_attrs = jornada_row["atributos"]
                if isinstance(raw_attrs, dict):
                    attrs = dict(raw_attrs)
                elif isinstance(raw_attrs, str) and raw_attrs.strip():
                    try:
                        attrs = json.loads(raw_attrs)
                    except Exception:
                        attrs = {}

                attrs["venta_total"] = venta_total
                attrs["fecha_cierre"] = now.strftime("%Y-%m-%d %H:%M:%S")
                if principal_id and pid == principal_id and req.totalizadoresFinales:
                    attrs["totalizadoresFinales"] = req.totalizadoresFinales

                await database.execute(
                    """UPDATE jornadas
                       SET fecha_fin = :fecha_fin,
                           atributos = CAST(:atributos AS json)
                       WHERE id = :id""",
                    values={
                        "fecha_fin": now,
                        "atributos": json.dumps(attrs, default=str),
                        "id": jornada_pk,
                    },
                )
                cerrados.append({"jornada_id": jornada_pk, "grupo_jornada": grupo_j, "personas_id": pid, "venta_total": venta_total})

        if not cerrados:
            return {"exito": False, "mensaje": "No se encontraron turnos activos para cerrar"}

        # Obtener nombres de los promotores cerrados para notificar en tiempo real
        nombres_cerrados = []
        total_cerrado = 0.0
        for c in cerrados:
            total_cerrado += float(c.get("venta_total") or 0)
            p_row = await database.fetch_one(
                "SELECT nombre FROM personas WHERE id = :pid LIMIT 1",
                values={"pid": c["personas_id"]},
            )
            if p_row and p_row["nombre"]:
                nombres_cerrados.append(str(p_row["nombre"]))

        resumen_prom = ", ".join(nombres_cerrados) if nombres_cerrados else f"{len(cerrados)} promotor(es)"
        await notification_hub.broadcast({
            "type": "turno_cerrado",
            "severity": "info",
            "title": "Turno cerrado",
            "message": f"{resumen_prom} • Total vendido: ${total_cerrado:,.0f}",
            "grupo_jornada": grupo_cerrado,
        })

        print(f"[TURNOS] Cerrados {len(cerrados)} turno(s) OK en PostgreSQL (grupo={grupo_cerrado})")
        return {
            "exito": True,
            "mensaje": f"Turno finalizado correctamente ({len(cerrados)} promotor(es))",
            "data": {"cerrados": cerrados, "grupo_jornada": grupo_cerrado},
        }

    except Exception as e:
        import traceback
        traceback.print_exc()
        print(f"[TURNOS] Error finalizando turno: {e}")
        return {"exito": False, "mensaje": str(e)}


# ============================================================
# INFORMACIÓN DE TURNO / CONSOLIDADO / SOBRES (sin LazoExpress Node)
# ============================================================

class CrearSobreRequest(BaseModel):
    monto: float
    observacion: str = ""
    promotor_id: int = 0


async def _resolver_jornada_activa():
    row = await database.fetch_one(
        """
        SELECT j.grupo_jornada, j.personas_id, j.fecha_inicio,
               COALESCE(p.nombre, '') AS nombre,
               COALESCE(p.identificacion, '') AS identificacion
        FROM jornadas j
        LEFT JOIN personas p ON p.id = j.personas_id
        WHERE j.fecha_fin IS NULL
        ORDER BY j.id DESC
        LIMIT 1
        """
    )
    return dict(row) if row else None


@router.get("/informacion")
async def obtener_informacion_turno(promotor_id: int = 0):
    """
    Resumen completo del turno activo:
      - promotor_id > 0: Información individual de ese promotor
      - promotor_id == 0: Consolidado de toda la jornada activa
    """
    jornada = await _resolver_jornada_activa()
    if not jornada:
        return {"exito": False, "mensaje": "No hay turno activo"}

    jornada_id = int(jornada["grupo_jornada"])
    filtro_resp = "AND m.responsables_id = :pid" if promotor_id > 0 else ""
    params = {"jid": jornada_id}
    if promotor_id > 0:
        params["pid"] = promotor_id

    # 1. Ventas de combustible por producto
    rows_comb = await database.fetch_all(
        f"""
        SELECT COALESCE(p.descripcion, 'COMBUSTIBLE') AS producto,
               COUNT(DISTINCT m.id) AS ventas,
               COALESCE(SUM(d.cantidad), 0) AS galones,
               COALESCE(SUM(d.sub_total), 0) AS total
        FROM ct_movimientos m
        JOIN ct_movimientos_detalles d ON d.movimientos_id = m.id
        LEFT JOIN productos p ON p.id = d.productos_id
        WHERE m.jornadas_id = :jid AND m.tipo = '017' {filtro_resp}
        GROUP BY COALESCE(p.descripcion, 'COMBUSTIBLE')
        ORDER BY total DESC
        """,
        params,
    )
    por_producto = [
        {
            "producto": r["producto"],
            "ventas": int(r["ventas"]),
            "galones": float(r["galones"]),
            "total": float(r["total"]),
        }
        for r in rows_comb
    ]

    # 2. Ventas de canastilla / market
    row_can = await database.fetch_one(
        f"""
        SELECT COUNT(*) AS ventas, COALESCE(SUM(m.venta_total), 0) AS total
        FROM ct_movimientos m
        WHERE m.jornadas_id = :jid AND m.tipo = '009' {filtro_resp}
        """,
        params,
    )
    total_canastilla = float(row_can["total"]) if row_can else 0.0
    ventas_canastilla = int(row_can["ventas"]) if row_can else 0

    # 3. Desglose por medio de pago
    rows_mp = await database.fetch_all(
        f"""
        SELECT COALESCE(mp.descripcion, 'EFECTIVO') AS medio,
               COUNT(DISTINCT m.id) AS ventas,
               COALESCE(SUM(mmp.valor_total), 0) AS total
        FROM ct_movimientos m
        JOIN ct_movimientos_medios_pagos mmp ON mmp.ct_movimientos_id = m.id
        LEFT JOIN ct_medios_pagos mp ON mp.id = mmp.ct_medios_pagos_id
        WHERE m.jornadas_id = :jid AND m.tipo IN ('017', '009') {filtro_resp}
        GROUP BY COALESCE(mp.descripcion, 'EFECTIVO')
        ORDER BY total DESC
        """,
        params,
    )
    por_medio_pago = [
        {
            "medio": r["medio"],
            "ventas": int(r["ventas"]),
            "total": float(r["total"]),
        }
        for r in rows_mp
    ]

    # 4. Sobres consignados (tipo = '018')
    row_sob = await database.fetch_one(
        f"""
        SELECT COUNT(*) AS cantidad, COALESCE(SUM(m.venta_total), 0) AS total
        FROM ct_movimientos m
        WHERE m.jornadas_id = :jid AND m.tipo = '018' {filtro_resp}
        """,
        params,
    )
    cantidad_sobres = int(row_sob["cantidad"]) if row_sob else 0
    total_sobres = float(row_sob["total"]) if row_sob else 0.0

    total_combustible = sum(p["total"] for p in por_producto)
    total_galones = sum(p["galones"] for p in por_producto)
    ventas_combustible = sum(p["ventas"] for p in por_producto)
    total_efectivo = sum(
        mp["total"] for mp in por_medio_pago if "EFECTIVO" in mp["medio"].upper()
    )

    return {
        "exito": True,
        "jornada_id": jornada_id,
        "es_consolidado": promotor_id == 0,
        "promotor": jornada["nombre"] if promotor_id > 0 else "CONSOLIDADO ESTACIÓN",
        "fecha_inicio": str(jornada["fecha_inicio"]),
        "resumen": {
            "total_combustible": total_combustible,
            "total_galones": round(total_galones, 3),
            "ventas_combustible": ventas_combustible,
            "total_canastilla": total_canastilla,
            "ventas_canastilla": ventas_canastilla,
            "total_general": total_combustible + total_canastilla,
            "cantidad_ventas": ventas_combustible + ventas_canastilla,
            "total_efectivo": total_efectivo,
            "cantidad_sobres": cantidad_sobres,
            "total_sobres": total_sobres,
            "efectivo_en_caja": max(0.0, total_efectivo - total_sobres),
        },
        "por_producto": por_producto,
        "por_medio_pago": por_medio_pago,
    }


@router.get("/sobres")
async def listar_sobres(promotor_id: int = 0):
    """Lista los sobres consignados en el turno activo y el efectivo disponible en caja."""
    jornada = await _resolver_jornada_activa()
    if not jornada:
        return {"exito": False, "mensaje": "No hay turno activo", "sobres": []}

    jornada_id = int(jornada["grupo_jornada"])
    filtro_resp = "AND m.responsables_id = :pid" if promotor_id > 0 else ""
    params = {"jid": jornada_id}
    if promotor_id > 0:
        params["pid"] = promotor_id

    rows = await database.fetch_all(
        f"""
        SELECT m.id, m.consecutivo, m.fecha, m.venta_total AS monto,
               m.atributos, COALESCE(p.nombre, '') AS operador
        FROM ct_movimientos m
        LEFT JOIN personas p ON p.id = m.responsables_id
        WHERE m.jornadas_id = :jid AND m.tipo = '018' {filtro_resp}
        ORDER BY m.id DESC
        """,
        params,
    )
    sobres = []
    for r in rows:
        attrs = r["atributos"]
        if isinstance(attrs, str):
            try:
                attrs = json.loads(attrs)
            except Exception:
                attrs = {}
        elif not isinstance(attrs, dict):
            attrs = {}
        sobres.append(
            {
                "id": int(r["id"]),
                "numero": int(r["consecutivo"] or 0),
                "fecha": str(r["fecha"]),
                "monto": float(r["monto"] or 0),
                "observacion": attrs.get("observaciones", ""),
                "operador": r["operador"],
            }
        )

    ef_row = await database.fetch_one(
        f"""
        SELECT COALESCE(SUM(mmp.valor_total), 0) AS total_efectivo
        FROM ct_movimientos m
        JOIN ct_movimientos_medios_pagos mmp ON mmp.ct_movimientos_id = m.id
        LEFT JOIN ct_medios_pagos mp ON mp.id = mmp.ct_medios_pagos_id
        WHERE m.jornadas_id = :jid AND m.tipo IN ('017', '009')
          AND UPPER(COALESCE(mp.descripcion, 'EFECTIVO')) LIKE '%EFECTIVO%' {filtro_resp}
        """,
        params,
    )
    total_efectivo = float(ef_row["total_efectivo"]) if ef_row else 0.0
    total_sobres = sum(s["monto"] for s in sobres)

    return {
        "exito": True,
        "jornada_id": jornada_id,
        "total_efectivo": total_efectivo,
        "total_sobres": total_sobres,
        "efectivo_disponible": max(0.0, total_efectivo - total_sobres),
        "sobres": sobres,
    }


@router.post("/sobres")
async def crear_sobre(req: CrearSobreRequest):
    """Registra una nueva consignación de sobre (ct_movimientos tipo='018')."""
    if req.monto <= 0:
        return {"exito": False, "mensaje": "El monto del sobre debe ser mayor a 0"}

    jornada = await _resolver_jornada_activa()
    if not jornada:
        return {"exito": False, "mensaje": "No hay turno activo"}

    jornada_id = int(jornada["grupo_jornada"])
    responsable_id = req.promotor_id if req.promotor_id > 0 else int(jornada["personas_id"])
    emp_row = await database.fetch_one("SELECT id FROM empresas ORDER BY id ASC LIMIT 1")
    empresa_id = int(emp_row["id"]) if emp_row else 1
    eq_row = await database.fetch_one("SELECT id FROM equipos ORDER BY id ASC LIMIT 1")
    equipo_id = int(eq_row["id"]) if eq_row else None

    cnt_row = await database.fetch_one(
        "SELECT COUNT(*) + 1 AS num FROM ct_movimientos WHERE jornadas_id = :jid AND tipo = '018'",
        {"jid": jornada_id},
    )
    num_sobre = int(cnt_row["num"]) if cnt_row else 1
    now = datetime.now()
    atributos = {
        "observaciones": req.observacion.strip(),
        "numero_sobre": num_sobre,
        "responsables_nombre": jornada["nombre"],
    }

    row = await database.fetch_one(
        """
        INSERT INTO ct_movimientos (
            empresas_id, tipo, estado_movimiento, estado, fecha,
            consecutivo, responsables_id, personas_id,
            costo_total, venta_total, impuesto_total, descuento_total,
            sincronizado, equipos_id, atributos, impreso, uso_dolar,
            jornadas_id, prefijo, tipo_negocio
        ) VALUES (
            :empresas_id, '018', '018001', 'A', :fecha,
            :consecutivo, :responsables_id, :responsables_id,
            0, :monto, 0, 0,
            '0', :equipos_id, CAST(:atributos AS json), 'N', 0,
            :jornadas_id, 'SOB', 1
        )
        RETURNING id
        """,
        {
            "empresas_id": empresa_id,
            "fecha": now,
            "consecutivo": num_sobre,
            "responsables_id": responsable_id,
            "monto": req.monto,
            "equipos_id": equipo_id,
            "atributos": json.dumps(atributos, ensure_ascii=False),
            "jornadas_id": jornada_id,
        },
    )
    return {
        "exito": True,
        "mensaje": f"Sobre #{num_sobre} registrado correctamente",
        "sobre_id": int(row["id"]),
        "numero": num_sobre,
    }
