from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional
from app.database import database, database_registry
from app.config import settings

router = APIRouter()

class SupervisorAuthRequest(BaseModel):
    username: str
    password: str
    modulo: Optional[str] = None  # Ej: 'CONSUMO_PROPIO', 'ANULACIONES', 'VENTA_MANUAL'

class SupervisorAuthResponse(BaseModel):
    exito: bool
    mensaje: str
    supervisor_id: Optional[int] = None
    supervisor_nombre: Optional[str] = None
    es_admin: bool = False

@router.post("/autorizar-supervisor", response_model=SupervisorAuthResponse)
async def autorizar_supervisor(req: SupervisorAuthRequest):
    """
    Valida credenciales de administrador exactamente igual que FindAdminUseCase en Java EE:
    1. Primero en lazoexpressregistry (usuarios + personas + perfiles por usuario y pin numérico)
    2. Luego en lazoexpresscore (wacher_api_usuarios + personas + perfiles por usuario y md5(clave))
    """
    user_clean = req.username.strip()
    pass_clean = req.password.strip()

    if not user_clean or not pass_clean:
        raise HTTPException(status_code=400, detail="Debe ingresar identificación/usuario y PIN")

    # 1. Buscar en LAZOEXPRESSREGISTRY (FIND_ADMIN_REGISTRY)
    if pass_clean.isdigit():
        try:
            row_reg = await database_registry.fetch_one(
                """
                SELECT p.id, p.nombres AS nombre, pf.tipo AS tipo_perfil, pf.descripcion AS perfil
                FROM usuarios u
                INNER JOIN personas p ON u.personas_id = p.id
                INNER JOIN perfiles pf ON p.perfiles_id = pf.id
                WHERE u.estado IN ('A')
                  AND u.usuario = :u
                  AND pin = :pin_val
                LIMIT 1
                """,
                {"u": user_clean, "pin_val": int(pass_clean)},
            )
            if row_reg:
                nombre = str(row_reg["nombre"] or user_clean)
                print(f"[AUTH] Autorizado en REGISTRY: {nombre} (id={row_reg['id']}, perfil={row_reg['perfil']}) modulo={req.modulo}")
                return SupervisorAuthResponse(
                    exito=True,
                    mensaje=f"Autorizado por {nombre}",
                    supervisor_id=int(row_reg["id"]),
                    supervisor_nombre=nombre,
                    es_admin=True,
                )
        except Exception as e:
            print(f"[AUTH] Error consultando lazoexpressregistry: {e}")

    # 2. Buscar en LAZOEXPRESSCORE (FIND_ADMIN_CORE: wacher_api_usuarios con md5)
    try:
        row_core = await database.fetch_one(
            """
            SELECT p.id, p.nombre, pf.tipo AS tipo_perfil, pf.descripcion AS perfil
            FROM wacher_api_usuarios wau
            INNER JOIN personas p ON wau.persona_id = p.id
            INNER JOIN perfiles pf ON p.perfiles_id = pf.id
            WHERE wau.usuario = :u
              AND wau.clave = md5(:p)
              AND p.perfiles_id != 8
            LIMIT 1
            """,
            {"u": user_clean, "p": pass_clean},
        )
        if row_core:
            nombre = str(row_core["nombre"] or user_clean)
            print(f"[AUTH] Autorizado en CORE: {nombre} (id={row_core['id']}, perfil={row_core['perfil']}) modulo={req.modulo}")
            return SupervisorAuthResponse(
                exito=True,
                mensaje=f"Autorizado por {nombre}",
                supervisor_id=int(row_core["id"]),
                supervisor_nombre=nombre,
                es_admin=True,
            )
    except Exception as e:
        print(f"[AUTH] Error consultando wacher_api_usuarios en core: {e}")

    # 3. Fallback controlado solo en DEBUG
    if getattr(settings, "DEBUG", False) and user_clean.lower() == "admin" and pass_clean == "1234":
        return SupervisorAuthResponse(
            exito=True,
            mensaje="Autorización exitosa (Administrador)",
            supervisor_id=1,
            supervisor_nombre="ADMINISTRADOR",
            es_admin=True,
        )

    raise HTTPException(status_code=401, detail="Credenciales incorrectas o usuario no es Administrador")
