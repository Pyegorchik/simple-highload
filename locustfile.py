from locust import HttpUser, task, between
import random
import time
import json

class MetricsUser(HttpUser):
    wait_time = between(0.001, 0.01)  # Минимальная задержка для высокой нагрузки
    
    def on_start(self):
        """Инициализация при старте пользователя"""
        self.device_ids = [f"device_{i}" for i in range(1, 11)]
    
    @task(10)
    def send_metric(self):
        """Отправка метрики (основная нагрузка)"""
        device_id = random.choice(self.device_ids)
        
        # Генерируем реалистичные метрики
        cpu = random.gauss(50, 15)  # Нормальное распределение
        cpu = max(0, min(100, cpu))  # Ограничиваем 0-100
        
        # Периодически добавляем аномалии
        if random.random() < 0.05:  # 5% аномалий
            cpu = random.choice([random.uniform(0, 10), random.uniform(90, 100)])
        
        rps = random.gauss(500, 100)
        rps = max(0, rps)
        
        if random.random() < 0.05:  # 5% аномалий
            rps = random.uniform(1500, 2000)
        
        payload = {
            "timestamp": int(time.time()),
            "device_id": device_id,
            "cpu": round(cpu, 2),
            "rps": round(rps, 2)
        }
        
        self.client.post("/metrics", 
                        json=payload,
                        headers={"Content-Type": "application/json"})
    
    @task(2)
    def analyze_cpu(self):
        """Запрос анализа CPU"""
        device_id = random.choice(self.device_ids)
        self.client.get(f"/analyze?device_id={device_id}&type=cpu")
    
    @task(2)
    def analyze_rps(self):
        """Запрос анализа RPS"""
        device_id = random.choice(self.device_ids)
        self.client.get(f"/analyze?device_id={device_id}&type=rps")
    
    @task(1)
    def health_check(self):
        """Проверка здоровья сервиса"""
        self.client.get("/health")


# Для запуска из командной строки:
# locust -f locustfile.py --host=http://localhost:8080 --users=100 --spawn-rate=10 --run-time=5m

# Или через Apache Bench для простого теста:
# ab -n 10000 -c 100 -p metric.json -T application/json http://localhost:8080/metrics

# Содержимое metric.json для ab:
"""
{
    "timestamp": 1703764800,
    "device_id": "device_1",
    "cpu": 55.5,
    "rps": 500.0
}
"""