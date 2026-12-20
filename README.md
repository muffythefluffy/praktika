# Сервис мониторинга и анализа данных с дашбордом (Погода в Тюмени)

запуск сия чуда:
```bash
sudo docker compose up -d --build
```

если докера нету, ставить его не охота, а сидите вы не на винде:
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn main:app --reload
```

а потом бота где-нибудь в отдельной сессии терминала:
```bash
python bot.py
```

поднимается на 8000 порту

не благодарите

скриншотики:
![alt text](image.png)
![alt text](image-1.png)
