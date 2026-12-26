#!/usr/bin/env python3
import csv
import json
import random
import subprocess
import time

CSV_FILE = "oanda_dataset.csv"
SLEEP_SEC = 0.0001  

cmd = [
    "docker", "exec", "-i", "kafka-kraft-single",
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", "oanda_stream",
    "--producer-property", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
]

proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True)
print("Генератор Python запущен (Ctrl+C для остановки)...")

i = 1
try:
    with open(CSV_FILE, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            msg = {
                "instrument": str(row["instrument"]),
                "granularity": str(row["granularity"]),
                "time": str(row["time"]),
                "open": str(row["open"]),
                "high": str(row["high"]),
                "low": str(row["low"]),
                "close": str(row["close"]),
                "volume": str(row["volume"]),
            }

            # Некорректный JSON
            if i % 25 == 0:
                line = '38 {"433",>} { qwer34' + str(i)
                tag = "BROKEN_JSON"
                info = line

            # Бизнес-аномалии
            elif i % 10 == 0:
                error_type = random.choice([
                    "negative_price",
                    "incorrect_high",
                    "bad_instrument",
                    "bad_time",
                    "missing_field"
                ])
                if error_type == "negative_price":
                    msg["open"] = random.choice([f"-{msg['open']}", "-100"])
                elif error_type == "incorrect_high":
                    msg["high"] = "0.00001"
                elif error_type == "bad_instrument":
                    msg["instrument"] = random.choice(["OPS_OPS", "Доллар_Евро", "$$$"])
                elif error_type == "bad_time":
                    msg["time"] = random.choice(["+ 1-909-99-99-09 - phone", ""])
                elif error_type == "missing_field":
                    msg["close"] = ""

                line = json.dumps(msg)
                tag = f"ERROR:{error_type}"
                info = f"{msg['instrument']}, time={msg['time']}, open={msg['open']}, close={msg['close']}, high={msg['high']}"

            # Нетронутые сообщения из csv
            else:
                line = json.dumps(msg)
                tag = "VALID"
                info = f"{msg['instrument']}, time={msg['time']}, open={msg['open']}, close={msg['close']}, high={msg['high']}"

            proc.stdin.write(line + "\n")
            proc.stdin.flush()

            if i <= 15 or i % 10 == 0:
                #print(f"[#{i}] [{tag}] Sent: {info}")
                pass 
                
            i += 1
            # time.sleep(SLEEP_SEC)

except KeyboardInterrupt:
    print("\nОстановка генератора...")
    proc.stdin.close()
    proc.wait()
    print(f"Всего отправлено сообщений: {i - 1}")
    
print("Весь датасет загружен!")
