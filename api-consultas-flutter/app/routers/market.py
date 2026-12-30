"""
Router para módulo Market / Kiosko (productos con tipoStore IN ('K', 'T')).
Comparte los flujos de pago, facturación, historial e impresión con Canastilla.
"""
import json as json_lib
from typing import Optional

from fastapi import APIRouter, HTTPException, Query

from app.database import database_registry
from app.routers.canastilla import (
    IDENTIFICADOR_CODIGO_BARRA,
    ImprimirCanastillaRequest,
    ProcesarVentaRequest,
    imprimir_canastilla,
    obtener_config_facturacion,
    obtener_historial,
    obtener_medios_pago,
    procesar_venta,
)

router = APIRouter()


@router.get("/productos")
async def obtener_productos_market(
    page: int = Query(1, ge=1, description="Página"),
    page_size: int = Query(50, ge=1, le=200, description="Productos por página"),
    buscar: Optional[str] = Query(None, description="Buscar por nombre o PLU"),
    categoria_id: Optional[int] = Query(None, description="Filtrar por categoría ID"),
):
    """Obtener productos de Market / Kiosko (tipoStore IN ('K', 'T'))."""
    try:
        offset = (page - 1) * page_size
        where_extra = ""
        params = {"limit_val": page_size, "offset_val": offset}

        if buscar:
            where_extra += " AND (p.descripcion ILIKE :buscar OR p.plu ILIKE :buscar_plu)"
            params["buscar"] = f"%{buscar}%"
            params["buscar_plu"] = f"%{buscar}%"

        if categoria_id and categoria_id > 0:
            where_extra += " AND g.id = :cat_id"
            params["cat_id"] = categoria_id

        query = f"""
            SELECT * FROM (
                SELECT p.id, p.plu, p.estado, p.unidades_medida,
                    p.descripcion, p.precio, p.tipo,
                    p.cantidad_ingredientes, p.cantidad_impuestos,
                    COALESCE(g.id, -1) AS categoria_id,
                    COALESCE(g.grupo, 'KIOSKO') AS categoria_descripcion,
                    COALESCE((
                        SELECT identificador FROM identificadores i2
                        WHERE entidad_id = p.id AND origen = :origen_cb LIMIT 1
                    ), '') AS codigo_barra,
                    COALESCE((
                        SELECT array_to_json(array_agg(row_to_json(t))) FROM (
                            SELECT i.id AS impuesto_id, i.descripcion, productos_id,
                                   iva_incluido, porcentaje_valor, valor
                            FROM public.productos_impuestos pi
                            INNER JOIN impuestos i ON i.id = pi.impuestos_id
                            WHERE pi.productos_id = p.id
                        ) t
                    ), '[]') AS impuestos,
                    COALESCE((
                        SELECT array_to_json(array_agg(row_to_json(t))) FROM (
                            SELECT pc.*, bp2.costo AS ing_costo, bp2.saldo AS ing_saldo,
                                   pi2.descripcion AS ing_descripcion, pi2.tipo AS ing_tipo
                            FROM productos_compuestos pc
                            INNER JOIN bodegas_productos bp2 ON pc.ingredientes_id = bp2.productos_id
                            INNER JOIN bodegas b2 ON bp2.bodegas_id = b2.id
                            INNER JOIN productos pi2 ON pi2.id = pc.ingredientes_id
                            WHERE pc.productos_id = p.id AND b2.estado != 'I'
                        ) t
                    ), '[]') AS ingredientes,
                    COALESCE(bp.saldo, 0) AS saldo,
                    COALESCE(bp.costo, 0) AS costo,
                    Count(p.id) OVER() AS total_registros
                FROM productos p
                LEFT JOIN bodegas_productos bp ON bp.productos_id = p.id
                LEFT JOIN grupos_entidad ge ON p.id = ge.entidad_id
                LEFT JOIN grupos g ON ge.grupo_id = g.id
                WHERE p.estado IN ('A', 'B')
                    AND p.puede_vender = 'S'
                    AND COALESCE(CAST(p_atributos AS json)->>'tipoStore', 'C') IN ('K', 'T')
                    {where_extra}
                ORDER BY p.descripcion
            ) productos
            WHERE tipo <> -1
            LIMIT :limit_val OFFSET :offset_val
        """

        params["origen_cb"] = IDENTIFICADOR_CODIGO_BARRA
        rows = await database_registry.fetch_all(query, params)

        total = 0
        productos = []
        for row in rows:
            r = dict(row)
            if total == 0:
                total = r.get("total_registros", 0)

            impuestos_raw = r.get("impuestos", "[]")
            impuestos = json_lib.loads(impuestos_raw) if isinstance(impuestos_raw, str) else (impuestos_raw or [])
            ingredientes_raw = r.get("ingredientes", "[]")
            ingredientes = json_lib.loads(ingredientes_raw) if isinstance(ingredientes_raw, str) else (ingredientes_raw or [])

            tipo = r.get("tipo", 0) or 0
            productos.append({
                "id": r.get("id"),
                "plu": r.get("plu", ""),
                "descripcion": r.get("descripcion", ""),
                "precio": float(r.get("precio", 0) or 0),
                "tipo": tipo,
                "estado": r.get("estado", ""),
                "unidades_medida": r.get("unidades_medida", ""),
                "saldo": float(r.get("saldo", 0) or 0),
                "costo": float(r.get("costo", 0) or 0),
                "codigo_barra": r.get("codigo_barra", ""),
                "categoria_id": r.get("categoria_id", -1),
                "categoria_descripcion": r.get("categoria_descripcion", "KIOSKO"),
                "cantidad_impuestos": r.get("cantidad_impuestos", 0),
                "cantidad_ingredientes": r.get("cantidad_ingredientes", 0),
                "es_compuesto": tipo in (25, 32),
                "impuestos": impuestos,
                "ingredientes": ingredientes,
            })

        return {
            "total": total,
            "page": page,
            "page_size": page_size,
            "productos": productos,
        }
    except Exception as e:
        print(f"[MARKET] Error obteniendo productos: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/categorias")
async def obtener_categorias_market():
    """Obtener categorías con productos activos de Market / Kiosko."""
    try:
        query = """
            SELECT DISTINCT
                COALESCE(g.id, -1) AS id,
                COALESCE(g.grupo, 'KIOSKO') AS descripcion,
                COUNT(DISTINCT p.id) AS cantidad_productos
            FROM productos p
            LEFT JOIN grupos_entidad ge ON p.id = ge.entidad_id
            LEFT JOIN grupos g ON ge.grupo_id = g.id
            WHERE p.estado IN ('A', 'B')
                AND p.puede_vender = 'S'
                AND COALESCE(CAST(p_atributos AS json)->>'tipoStore', 'C') IN ('K', 'T')
            GROUP BY g.id, g.grupo
            ORDER BY descripcion
        """
        rows = await database_registry.fetch_all(query)
        return {
            "categorias": [
                {
                    "id": r["id"],
                    "descripcion": r["descripcion"],
                    "cantidad_productos": r["cantidad_productos"],
                }
                for r in rows
            ]
        }
    except Exception as e:
        print(f"[MARKET] Error obteniendo categorías: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/medios-pago")
async def obtener_medios_pago_market():
    return await obtener_medios_pago()


@router.get("/config-facturacion")
async def obtener_config_facturacion_market():
    return await obtener_config_facturacion()


@router.post("/procesar-venta")
async def procesar_venta_market(req: ProcesarVentaRequest):
    return await procesar_venta(req)


@router.get("/historial")
async def obtener_historial_market(
    fecha_inicio: Optional[str] = Query(None),
    fecha_fin: Optional[str] = Query(None),
    promotor_id: Optional[int] = Query(None),
    limite: int = Query(50, ge=1, le=200),
):
    return await obtener_historial(
        fecha_inicio=fecha_inicio,
        fecha_fin=fecha_fin,
        promotor_id=promotor_id,
        limite=limite,
    )


@router.post("/imprimir")
async def imprimir_market(req: ImprimirCanastillaRequest):
    return await imprimir_canastilla(req)
