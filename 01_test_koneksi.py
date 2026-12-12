import asyncio
import json
from datetime import datetime, timezone
import websockets

URL = "wss://data-stream.binance.vision:443/ws/btcusdt@aggTrade"

async def test_stream():
    print(f"Menghubungkan ke: {URL}")
    async with websockets.connect(URL) as ws:
        print("STATUS: Koneksi WebSocket BERHASIL! Mengambil 5 sampel data aktual...\n")
        samples = []
        for i in range(5):
            msg = await ws.recv()
            received_at = datetime.now(timezone.utc).isoformat()
            data = json.loads(msg)
            samples.append({
                "received_at_utc": received_at,
                "payload": data
            })
            print(
                f"[{i+1}] Symbol: {data['s']} | AggID: {data['a']} | "
                f"TradeTime(ms): {data['T']} | Price: {data['p']} | Qty: {data['q']}"
            )
            print(f"    Raw JSON: {msg}\n")

        with open("sample_aktual.json", "w", encoding="utf-8") as f:
            json.dump(samples, f, indent=2)

        print("SELESAI: 5 sampel data aktual berhasil disimpan ke 'sample_aktual.json'.")

if __name__ == "__main__":
    asyncio.run(test_stream())
