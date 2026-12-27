# QUAD 30m v1.4 — запуск без quad.py и без обязательного обновления reports.py

Причина ModuleNotFoundError: в Railway контейнере не было quad.py. Теперь код QUAD перенесён внутрь worker.py. Для обновления достаточно заменить один worker.py; старые Dockerfile и reports.py подходят. Учтён старый reports.settle без аргумента allow_reverse: расчёт исхода QUAD теперь встроен в worker.py. Если используете наш Dockerfile, он снова копирует только базовые файлы.

# QUAD 30m v1.1 — изменения

1. Добавлен `quad.py`: Bollinger(20,2)+RSI(14), POC 120/40, тело свечи, контр-дневной режим, ATR-квантиль Q75.
2. `worker.py`: по умолчанию `STRATEGY=quad`, `TFS=30m`; QUAD-сканер использует ключ `SYMBOL:30m:Q`.
3. `reports.settle`: для QUAD `allow_reverse=False`; встречный сигнал не закрывает сделку.
4. `advance_quad`: только TP/SL; противоположный сигнал игнорируется.
5. `Dockerfile`: добавлен `quad.py`.
6. Legacy D55 доступен через `STRATEGY=d55`.

Перед деплоем: сделайте бэкап Volume `/data`; старые открытые сделки D55 остаются в БД и продолжают сопровождаться live-монитором, новые QUAD-сделки пишутся отдельно.
