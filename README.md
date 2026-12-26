# Loadwatch

Сервис принимает измерения CPU и RPS от нескольких источников. Для каждого потока рассчитывается прогноз на следующий шаг. В ответе отмечаются отклонения по обеим метрикам и превышение порога RPS.

## Локальный запуск

Нужны Go 1.22 или новее и Redis. По умолчанию используются `127.0.0.1:6379` и порог 800 RPS. Их можно изменить через `REDIS_ADDR` и `RPS_LIMIT`.

```sh
docker run -d --rm --name samples -p 127.0.0.1:6379:6379 redis:7.4-alpine
go run ./cmd/loadwatch
```

## API

`POST /metrics?source=shop` принимает один объект JSON до 1024 байт. Имя источника содержит от 1 до 32 строчных латинских букв, цифр или дефисов.

```json
{"timestamp":1798282800,"cpu":36.4,"rps":620}
```

Все три поля обязательны. Время передаётся в секундах Unix от 1 до 253402300799, загрузка CPU в процентах от 0 до 100, частота запросов источника в RPS от 0 до 10^12. Каждая запись считается отдельным наблюдением. Порядок задаётся транзакциями Redis. Для строгого порядка клиенту нужно дождаться ответа перед следующей отправкой.

`GET /analyze?source=shop` возвращает последний результат в том же формате, что и POST. В полях `cpu` и `rps` доступны текущее значение `value`, прогноз `forecast`, оценка `z_score` и признак отклонения `outlier`. Поле `anomaly` учитывает оба сигнала. Поле `high_load` показывает, что среднее по полному окну превысило `RPS_LIMIT`.

Для прогноза берутся последние 50 значений, при прогреве используются все доступные. Начиная с 51-го события текущее значение сравнивается со средним по предыдущим 50. Если модуль z-score больше 2, фиксируется аномалия. На постоянном ряду аномалией считается любое изменение. При нулевой дисперсии и во время прогрева `z_score` равен `null`.

Окно хранится час с момента последней записи. Повторный GET получает результат из кеша в течение 30 секунд или до следующей записи. Заголовок `X-Cache` принимает значения `HIT`, `MISS` и `BYPASS`. Для пересчёта передаётся `Cache-Control: no-cache`.

При ошибке входных данных возвращается 400, при отсутствии истории 404. При перегрузке или недоступности Redis возвращается 503, при тайм-ауте обработки 504. Повторный POST может добавить дубликат.

Метрики Prometheus доступны по `GET /metrics`. Проба `GET /ready` проверяет связь с Redis. Профили pprof доступны только на `127.0.0.1:6060` в сетевом пространстве пода.

## Запуск в Kind

Команды рассчитаны на Bash, Docker с Linux-контейнерами, Kind, kubectl и Helm 3. Для стенда используется отдельный кластер. Redis работает без пароля и постоянного диска. Данные мониторинга и настройки Grafana также временные.

```sh
kind create cluster --name forecast --image kindest/node:v1.34.0 --wait 120s
docker build -t loadwatch:local .
kind load docker-image loadwatch:local --name forecast
kubectl create namespace loadwatch

helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/
helm repo add nginx-stable https://helm.nginx.com/stable
helm repo add bitnami https://charts.bitnami.com/bitnami
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo add grafana-community https://grafana-community.github.io/helm-charts
helm repo update
```

В локальном кластере Kind сертификат kubelet самоподписанный. Параметр `--kubelet-insecure-tls` применяется только на этом стенде.

```sh
helm upgrade --install metrics metrics-server/metrics-server -n kube-system \
  --version 3.14.0 --set image.tag=v0.8.0 \
  --set 'args[0]=--kubelet-insecure-tls' --wait

helm upgrade --install edge nginx-stable/nginx-ingress -n loadwatch \
  --version 2.9.2 --skip-crds --set controller.enableCustomResources=false \
  --set controller.watchNamespace=loadwatch --set controller.service.type=ClusterIP \
  --set-string controller.config.entries.worker-processes=2 \
  --set-string controller.config.entries.worker-connections=4096 \
  --set-string controller.config.entries.access-log-off=true --wait

helm upgrade --install cache bitnami/redis -n loadwatch \
  --version 28.3.20 -f deploy/redis.yaml --wait
kubectl -n loadwatch apply -f deploy/loadwatch.yaml
kubectl -n loadwatch rollout status deployment/loadwatch
```

Имя узла Ingress в заголовке Host должно быть `loadwatch.test`. Порт для доступа с рабочей машины открывается в отдельном терминале.

```sh
kubectl -n loadwatch port-forward svc/edge-nginx-ingress-controller 18080:80
```

## Мониторинг

```sh
helm upgrade --install monitor prometheus-community/prometheus -n loadwatch \
  --version 31.3.1 -f deploy/prometheus.yaml --wait --timeout 8m
helm upgrade --install ui grafana-community/grafana -n loadwatch \
  --version 15.6.0 --wait --timeout 8m
kubectl -n loadwatch get secret ui-grafana -o jsonpath='{.data.admin-password}' | base64 -d
kubectl -n loadwatch port-forward svc/ui-grafana 13000:80
```

В Grafana на http://127.0.0.1:13000 используется логин `admin`. В качестве источника данных Prometheus указывается `http://monitor-prometheus-server`, интервал сбора 10 секунд. Панели создаются в интерфейсе Grafana.

HPA получает загрузку CPU из Metrics Server. Порог 70% отсчитывается от запроса CPU в Deployment. Для обновления переменных окружения после изменения ConfigMap нужен `kubectl -n loadwatch rollout restart deployment/loadwatch`.
