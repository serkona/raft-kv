import requests
import time
import subprocess
import sys
import json
import random
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor

# Конфигурация
NODES = {
    "node1": "http://localhost:8081",
    "node2": "http://localhost:8082",
    "node3": "http://localhost:8083",
    "node4": "http://localhost:8084",
    "node5": "http://localhost:8085"
}

# Параметры
ELECTION_TIMEOUT = 5  # Секунды ожидания выборов
REPLICATION_TIMEOUT = 2 # Секунды ожидания репликации
REPORT_FILE = "test_report.md"

class TestReport:
    def __init__(self):
        self.lines = []
        self.results = []
        self.start_time = datetime.now()

    def log(self, message):
        timestamp = datetime.now().strftime("%H:%M:%S")
        formatted = f"[{timestamp}] {message}"
        print(formatted)
        self.lines.append(formatted)

    def header(self, title):
        msg = f"\n### {title}"
        print(msg)
        self.lines.append(msg)

    def record_result(self, name, success, details=""):
        status = "PASSED" if success else "FAILED"
        self.results.append({"name": name, "status": status, "details": details})
        self.log(f"РЕЗУЛЬТАТ: {name} -> {status}. {details}")

    def save(self):
        with open(REPORT_FILE, "w", encoding="utf-8") as f:
            f.write(f"# Отчет тестирования Raft KV\n")
            f.write(f"**Дата:** {self.start_time.strftime('%Y-%m-%d %H:%M:%S')}\n\n")
            
            f.write("## Сводка\n")
            f.write("| Тест-кейс | Статус | Детали |\n")
            f.write("|-----------|--------|--------|\n")
            for r in self.results:
                f.write(f"| {r['name']} | {r['status']} | {r['details']} |\n")
            
            f.write("\n## Лог выполнения\n")
            f.write("```\n")
            for line in self.lines:
                f.write(line + "\n")
            f.write("```\n")
        print(f"\nОтчет сохранен в {REPORT_FILE}")

report = TestReport()

# --- Вспомогательные функции ---

def get_debug(url):
    try:
        r = requests.get(f"{url}/debug", timeout=1)
        return r.text if r.status_code == 200 else None
    except:
        return None

def find_leader():
    report.log("Поиск лидера...")
    for name, url in NODES.items():
        info = get_debug(url)
        if info and "Role: LEADER" in info:
            report.log(f"Найден лидер: {name} по адресу {url}")
            return name, url
    report.log("Лидер не найден")
    return None, None

def get_node_role(url):
    info = get_debug(url)
    if not info: return "DOWN"
    if "Role: LEADER" in info: return "LEADER"
    if "Role: FOLLOWER" in info: return "FOLLOWER"
    if "Role: CANDIDATE" in info: return "CANDIDATE"
    return "UNKNOWN"

def put_kv(url, key, value):
    try:
        r = requests.put(f"{url}/kv?key={key}&val={value}", timeout=2)
        if r.status_code == 200:
            return True, r.text
        return False, f"Status {r.status_code}: {r.text}"
    except Exception as e:
        return False, str(e)

def get_kv(url, key):
    try:
        r = requests.get(f"{url}/kv?key={key}", timeout=1)
        if r.status_code == 200:
            return True, r.text
        return False, f"Status {r.status_code}"
    except Exception as e:
        return False, str(e)

def docker_control(action, node_name):
    try:
        subprocess.run(["docker-compose", action, node_name], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        report.log(f"Docker: {action} {node_name}")
        return True
    except subprocess.CalledProcessError:
        report.log(f"Команда Docker не удалась: {action} {node_name}")
        return False

def wait_for_cluster(seconds=5):
    report.log(f"Ожидание {seconds}с для стабилизации кластера...")
    time.sleep(seconds)

# --- Тестовые сценарии ---

def test_initial_election():
    report.header("Тест 1: Начальные выборы")
    wait_for_cluster(5)
    leader_name, _ = find_leader()
    if leader_name:
        report.record_result("Начальные выборы", True, f"Лидер: {leader_name}")
        return True
    else:
        report.record_result("Начальные выборы", False, "Лидер не выбран")
        return False

def test_basic_replication():
    report.header("Тест 2: Базовая репликация")
    leader_name, leader_url = find_leader()
    if not leader_url:
        report.record_result("Базовая репликация", False, "Нет лидера для записи")
        return False

    key = "test_key_1"
    val = "test_val_1"
    
    # Запись в лидера
    report.log(f"Запись {key}={val} в лидера {leader_name}")
    success, msg = put_kv(leader_url, key, val)
    if not success:
        report.record_result("Базовая репликация", False, f"Запись не удалась: {msg}")
        return False

    time.sleep(REPLICATION_TIMEOUT)

    # Чтение с последователей
    success_count = 0
    followers = [n for n in NODES if n != leader_name]
    for name in followers:
        url = NODES[name]
        if get_node_role(url) == "FOLLOWER":
            ok, res = get_kv(url, key)
            if ok and res == val:
                report.log(f"Данные верифицированы на {name}")
                success_count += 1
            else:
                report.log(f"Ошибка чтения с {name}: {res}")
    
    if success_count > 0:
        report.record_result("Базовая репликация", True, f"Реплицировано на {success_count} последователей")
        return True
    else:
        report.record_result("Базовая репликация", False, "Не удалось прочитать ни с одного последователя")
        return False

def test_concurrent_writes():
    report.header("Тест 3: Многопоточная запись (Нагрузка)")
    leader_name, leader_url = find_leader()
    if not leader_url:
        report.record_result("Многопоточная запись", False, "Нет лидера")
        return False

    THREAD_COUNT = 5
    REQUESTS_PER_THREAD = 10
    total_requests = THREAD_COUNT * REQUESTS_PER_THREAD
    
    report.log(f"Запуск {THREAD_COUNT} потоков по {REQUESTS_PER_THREAD} запросов...")
    
    def worker(thread_id):
        successes = 0
        for i in range(REQUESTS_PER_THREAD):
            key = f"t{thread_id}_k{i}"
            val = f"v{i}"
            ok, _ = put_kv(leader_url, key, val)
            if ok: successes += 1
        return successes

    with ThreadPoolExecutor(max_workers=THREAD_COUNT) as executor:
        results = list(executor.map(worker, range(THREAD_COUNT)))
    
    total_success = sum(results)
    report.log(f"Успешных записей: {total_success}/{total_requests}")
    
    # Проверка
    time.sleep(REPLICATION_TIMEOUT)
    verified = 0
    for t in range(THREAD_COUNT):
        for i in range(REQUESTS_PER_THREAD):
            key = f"t{t}_k{i}"
            expected = f"v{i}"
            ok, val = get_kv(leader_url, key)
            if ok and val == expected:
                verified += 1
                
    if verified == total_requests:
        report.record_result("Многопоточная запись", True, f"Все {total_requests} ключей записаны и прочитаны корректно")
        return True
    else:
        report.record_result("Многопоточная запись", False, f"Верифицировано только {verified}/{total_requests} ключей")
        return False

def test_leader_failover():
    report.header("Тест 4: Отказ лидера")
    leader_name, leader_url = find_leader()
    if not leader_url:
        return False

    report.log(f"Убиваем текущего лидера {leader_name}")
    docker_control("stop", leader_name)
    
    wait_for_cluster(ELECTION_TIMEOUT + 2)
    
    new_leader_name, new_leader_url = find_leader()
    
    if not new_leader_name:
        report.record_result("Отказ лидера", False, "Новый лидер не выбран")
        # Попытка восстановить для следующих тестов
        docker_control("start", leader_name)
        return False
    
    if new_leader_name == leader_name:
        report.record_result("Отказ лидера", False, "Старый лидер все еще числится лидером (неожиданно)")
        return False
        
    report.record_result("Отказ лидера", True, f"Выбран новый лидер: {new_leader_name}")
    
    # Проверка персистентности данных
    report.header("Тест 5: Персистентность данных")
    ok, res = get_kv(new_leader_url, "test_key_1")
    if ok and res == "test_val_1":
        report.record_result("Персистентность данных", True, "Данные пережили падение лидера")
    else:
        report.record_result("Персистентность данных", False, f"Данные потеряны. Получено: {res}")

    return True, leader_name # Возвращаем имя старого лидера для восстановления

def test_majority_survival():
    report.header("Тест 6: Выживание большинства (3/5 работают)")
    
    leader_name, leader_url = find_leader()
    if not leader_url: return False
    
    # Останавливаем 2 узла, которые НЕ являются лидером
    followers = [n for n in NODES if n != leader_name]
    nodes_to_stop = followers[:2]
    
    for n in nodes_to_stop:
        docker_control("stop", n)
        
    wait_for_cluster(2)
    
    # Пытаемся записать. Должно работать, так как 3 узла (Лидер + 2 фолловера) живы = Кворум
    key = "majority_key"
    val = "majority_val"
    report.log(f"Попытка записи при 3/5 живых узлах...")
    success, msg = put_kv(leader_url, key, val)
    
    if success:
        report.record_result("Выживание большинства", True, "Запись успешна при 2 отказавших узлах")
    else:
        report.record_result("Выживание большинства", False, f"Запись не удалась: {msg}")
        
    # Возвращаем узлы в строй
    for n in nodes_to_stop:
        docker_control("start", n)
    wait_for_cluster(5)
    return True

def test_old_leader_rejoin(old_leader_name):
    # Этот тест предполагает, что test_leader_failover уже прошел и old_leader_name остановлен
    report.header("Тест 7: Возвращение старого лидера")
    
    current_leader, leader_url = find_leader()
    if not leader_url: return
    
    # Пишем данные в новый кластер
    key = "new_era_key"
    val = "new_era_val"
    put_kv(leader_url, key, val)
    
    report.log(f"Запуск старого лидера {old_leader_name}...")
    docker_control("start", old_leader_name)
    wait_for_cluster(5)
    
    # Проверяем, что старый лидер синхронизировался
    url = NODES[old_leader_name]
    role = get_node_role(url)
    report.log(f"Роль старого лидера: {role}")
    
    ok, res = get_kv(url, key)
    if ok and res == val:
        report.record_result("Возвращение старого лидера", True, "Старый лидер получил новые данные")
    else:
        report.record_result("Возвращение старого лидера", False, f"Старый лидер не синхронизировался. Получено: {res}")


def test_minority_partition():
    report.header("Тест 8: Разделение меньшинства (Нет кворума)")
    
    # Убедимся, что все запущены
    for n in NODES:
        docker_control("start", n)
    wait_for_cluster(5)
    
    current_leader, _ = find_leader()
    if not current_leader:
        report.log("Пропуск теста разделения: Нет лидера")
        return

    # Нужно остановить 3 узла, чтобы осталось 2 (Меньшинство).
    followers = [n for n in NODES if n != current_leader]
    nodes_to_stop = followers[:3]
    
    for n in nodes_to_stop:
        report.log(f"Остановка {n}...")
        docker_control("stop", n)
    
    wait_for_cluster(3)
    
    # Попытка записи в текущего лидера
    report.log(f"Попытка записи в {current_leader} (в условиях разделения)...")
    success, msg = put_kv(NODES[current_leader], "part_key", "part_val")
    
    if not success:
        report.record_result("Разделение меньшинства", True, "Запись отклонена, как и ожидалось (Нет кворума)")
    else:
        report.record_result("Разделение меньшинства", False, "Запись прошла успешно несмотря на меньшинство (Неожиданно)")

    # Восстановление
    for n in nodes_to_stop:
        docker_control("start", n)
    wait_for_cluster(10)

def main():
    report.log("Запуск тестов Raft KV...")
    
    report.log("Проверка запуска всех узлов...")
    for n in NODES:
        docker_control("start", n)
    
    if test_initial_election():
        if test_basic_replication():
            test_concurrent_writes()
            test_majority_survival()
            
            res = test_leader_failover()
            if res and res[0]:
                old_leader = res[1]
                test_old_leader_rejoin(old_leader)
                
            test_minority_partition()
    
    report.save()

if __name__ == "__main__":
    main()
