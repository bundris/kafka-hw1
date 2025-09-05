# Homework 1
Нужно было поднять кластер kafka, создать топик и написать приложение,
которое пишет в этот топик и читает данные из него. Для записи нужно 
реализовать Producer, для чтения и обработки - single consumer и batch consumer.

## Решение

### Инфраструктура
Кластер kafka поднимается с помощью infrastructure/docker-compose.yml.
```shell
docker compose -f ./infrastructure/docker-compose.yml up -d
```
После того как кластер поднят (можно отследить по логам или состоянию в ui интерфейсе)
нужно создать топик с помощью 
```shell
sh ./infrastructure/create_topic.sh
```

### Приложение
Реализация на Go, приложение состоит из пакетов:
- config (функции загрузки конфигов для consumer / producer)
- consumer (реализация single consumer и batch consumer)
- producer (реализация producer)
- message (модель данных, которые будем передавать в топике)

Приложение запускается через main.go и стартует все сущности вместе.
Параметры конфигурации клиентов (consumers и produ cer) берутся из .env файла.

Чтобы было удобней воспринимать логи, им присвоены цвета:
- producer красный
- single consumer зеленый
- batch consumer синий

Для запуска использовать
```shell
go run main.go
```