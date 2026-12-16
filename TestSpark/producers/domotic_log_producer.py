import random
import uuid
import json
import os
import time

GENERATION_DELAY_SECONDS = 3

def _add_thermostat_values(log):
    print("*TRACE* _add_thermostat_value")

    log["temperature"] = round(random.uniform(18,28),1)
    log["humidity"] = round(random.uniform(30,70),1)

    return True

def _add_air_quality_values(log):
    print("*TRACE* _add_air_quality_value")

    log["co2_level"] = round(random.uniform(18,28),1)
    log["particle_level"] = round(random.uniform(0,50),1)

    return True

def generate_log():
    print("generate_log")

    log_id = str(uuid.uuid4())
    producer_id = str(uuid.uuid4())

    result = {
        "log_id": log_id
        , "producer_id": producer_id
    }

    device_type = random.choice(
        [
            "THERMOSTAT"
            , "AIR_QUALITY"
        ]
    )

    result["device_type"] = device_type

    if device_type == "THERMOSTAT":
        _add_thermostat_values(result)
    elif device_type == "AIR_QUALITY":
        _add_air_quality_values(result)

    print("*TRACE* Generando nuevo log")
    print("Id log: " + log_id)
    print("Device: " + device_type)

    return result


def write_log(log):
    print("*TRACE* write_log")

    with open(f"./logs/{log["log_id"]}.tmp", "w",encoding="utf-8") as json_file:
        json.dump(
            log
            , json_file
            , ensure_ascii=False
            , indent=4
        )

    os.replace( #ESTO ES UNA ACCIÓN DEFENSIVA PARA CONCURRENCIA
        f"./logs/{log["log_id"]}.tmp"
        , f"./logs/{log["log_id"]}.json"
    )


def main():
    print("*TRACE* INICIANDO DOMOTIC PRODUCER")

    while True:
        log = generate_log()

        write_log(log)

        print("\nINICIANDO ESPERA PARA EL SIGUIENTE LOG")
        time.sleep(GENERATION_DELAY_SECONDS)
        print("\nESPERA TERMINADA PARA EL SIGUIENTE LOG")

if __name__ == "__main__":
    main()