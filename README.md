![alt text](image-1.png)

Запуск:
```bash
docker compose up -d --build
```

Запуск без докера на Linux/MacOS:
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env # в .env необходимо вписать токент для ТГ-бота
```

Windows не поддеживается.