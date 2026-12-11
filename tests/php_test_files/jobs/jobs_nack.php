<?php

ini_set("display_errors", "stderr");
require dirname(__DIR__) . "/vendor/autoload.php";

$consumer = new Spiral\RoadRunner\Jobs\Consumer();

while ($task = $consumer->waitTask()) {
    try {
        $mode = $task->getHeaderLine("mode");
        if ($mode === "drop") {
            $task->nack("drop", false);
            continue;
        }

        if ($mode === "requeue") {
            $marker = sys_get_temp_dir() . "/rr_amqp1_nack_" . preg_replace('/[^a-zA-Z0-9_-]/', '_', $task->getId());
            if (!file_exists($marker)) {
                file_put_contents($marker, "1");
                $task->nack("retry", true);
                continue;
            }
            @unlink($marker);
        }

        $task->ack();
    } catch (\Throwable $e) {
        $task->nack($e);
    }
}
