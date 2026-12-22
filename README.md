![alt text](image-1.png)

Запуск:
```bash
git clone https://github.com/muffythefluffy/praktika
cd praktika
cp .env.example .env # и добавьте токен ТГ-бота
docker compose up -d --build
```

Запуск без докера на Linux/MacOS:
```bash
git clone https://github.com/muffythefluffy/praktika
cd praktika
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env  # и добавьте токен ТГ-бота
chmod +x run.sh
./run.sh
```

Запуск на Windows не тестировался и не поддерживается.