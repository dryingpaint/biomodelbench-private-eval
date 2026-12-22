"""The hub's operator alert: the webhook message ends with the operator page's address."""
import json
import urllib.request

from bmb_eval import hub as hub_mod


class Store:
    def setting(self, key):
        return {"webhook": "https://hooks.example/x"} if key == "alerts" else None


def test_alert_links_the_operator_page(monkeypatch):
    sent = []

    class Resp:
        def read(self):
            return b"ok"
    monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout: sent.append(json.loads(req.data)) or Resp())
    hub_mod.alert(Store(), "setup failed for task t (code C) at checking their data: data_problem")
    assert sent == [{"text": "[bmb-hub] setup failed for task t (code C) at checking their data: data_problem\n"
                             "https://biomodelbench.org/ops/hub/"}]
