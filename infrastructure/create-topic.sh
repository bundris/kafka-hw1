#!/bin/bash

docker exec -it kafka1 kafka-topics --create --topic uppercase --partitions 3 --replication-factor 2 --bootstrap-server localhost:9092