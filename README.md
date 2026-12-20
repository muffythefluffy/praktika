# Сервис мониторинга и анализа данных с дашбордом (Погода в Тюмени)

запуск сия чуда:
```bash
sudo docker up -d --build
```

если докера нету и вы не на винде:
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn main:app --reload
```

а потом бота где-нибудь в отдельной сессиии терминала:
```bash
python bot.py
```

поднимается на 8000 порту

не благодорите