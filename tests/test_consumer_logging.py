import io
import json
import unittest
from contextlib import redirect_stdout

from src.streaming.consumer import log_event


class ConsumerLoggingTests(unittest.TestCase):
    def test_log_event_writes_json_line_to_file_and_stdout(self) -> None:
        event = {
            "topic": "transactions",
            "offset": 42,
            "status": "predicted",
            "fraud_probability": 0.25,
            "prediction": 0,
        }
        log_file = io.StringIO()
        output = io.StringIO()

        with redirect_stdout(output):
            log_event(log_file, event)

        self.assertEqual(json.loads(log_file.getvalue()), event)
        self.assertEqual(json.loads(output.getvalue()), event)
        self.assertTrue(log_file.getvalue().endswith("\n"))


if __name__ == "__main__":
    unittest.main()


# ---------------------------------------------------------------------------
# Test dosyası açıklaması
# ---------------------------------------------------------------------------
# Bu test, consumer.log_event(log_file, event) fonksiyonunun aynı olayı hem
# dosya benzeri nesneye hem stdout'a geçerli JSON satırı olarak yazmasını ve
# satır sonu eklemesini doğrular. StringIO gerçek log dosyası/terminal yerine
# kullanılır; redirect_stdout terminal çıktısını yakalar. Test broker veya
# model başlatmadan yalnızca loglama davranışını sınar.
