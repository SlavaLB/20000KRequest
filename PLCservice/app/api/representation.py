import asyncio
import random
from typing import Dict, List
import aiohttp

from fastapi import APIRouter

router = APIRouter()

# === Настройки ===
BACKEND_URL = "http://backend:8001/compute"
TOTAL_DEVICES = 20_000
BATCH_SIZE = 5
TICK_SECONDS = 1.0

# === Симуляция PLC устройств ===
devices: Dict[int, Dict[str, float]] = {
    i: {"sensor": 1, "actuator": 0.0}
    for i in range(1, TOTAL_DEVICES + 1)
}


# === Вспомогательная функция для отправки данных на backend ===
async def send_to_backend(session: aiohttp.ClientSession, batch: List[dict]):
    try:
        async with session.post(BACKEND_URL, json=batch, timeout=10) as resp:
            if resp.status != 200:
                print(f"[ERROR] Backend returned {resp.status}")
                return []
            return await resp.json()
    except Exception as e:
        print("[ERROR] Backend request failed:", e)
        return []


# === Фоновая задача ===
async def worker_loop():
    """
    Каждую секунду выбирает 5 устройств (по кругу),
    отправляет их sensor значения в backend,
    получает actuator значения и обновляет локальное состояние.
    """
    print("[INFO] PLCservice background worker started")

    async with aiohttp.ClientSession() as session:
        i = 0
        while True:
            # выбираем 5 элементов (по кругу)
            ids = list(devices.keys())[i:i + BATCH_SIZE]
            if not ids:  # если дошли до конца — начинаем заново
                i = 0
                continue

            batch = [{"id": did, "sensor": devices[did]["sensor"]} for did in ids]
            results = await send_to_backend(session, batch)

            for res in results:
                did = res["id"]
                new_val = res["actuator"]
                devices[did]["actuator"] = new_val
                devices[did]["sensor"] = new_val  # симулируем, что sensor = actuator

            i += BATCH_SIZE
            await asyncio.sleep(TICK_SECONDS)


# === Хук при старте приложения ===
@router.on_event("startup")
async def startup_event():
    await asyncio.create_task(worker_loop())
    print(f"[INFO] Initialized {TOTAL_DEVICES} PLC devices.")


# === Пример эндпоинтов ===
@router.get("/devices/sample")
async def get_sample():
    """Вернуть первые 10 устройств для отладки"""
    sample = {k: devices[k] for k in list(devices.keys())[:10]}
    return sample


@router.get("/devices/count")
async def get_count():
    """Проверить, сколько устройств хранится"""
    return {"count": len(devices)}


@router.get("/devices/info")
async def get_info():
    return devices[1]
