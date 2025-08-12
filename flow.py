from prefect import flow, task
from prefect.logging import get_run_logger
import random


@task(retries=2, retry_delay_seconds=1)
def check_random() -> bool:
    logger = get_run_logger()
    logger.info("Checking random condition...")
    if random.random() < 0.5:
        logger.info("Random condition met.")
        return True
    logger.info("Random condition not met.")
    return False


@task
def model_train() -> bool:
    logger = get_run_logger()
    logger.info("Training the model...")
    return True


@flow(name="periodic_check")
def periodic_check():
    logger = get_run_logger()
    check = check_random()
    if check:
        model_train()
    else:
        logger.info("No training needed this time.")


if __name__ == "__main__":
    periodic_check.serve(
        name="every-10s",
        interval=10
    )



