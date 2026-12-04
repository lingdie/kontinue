"""HTTP method regression coverage for SDK calls with and without a body."""
from unittest import TestCase
from unittest.mock import patch

from sdk.python.kontinue import Client


class HTTPMethodTest(TestCase):
    @patch("urllib.request.urlopen")
    def test_lifecycle_methods(self, open_request):
        open_request.return_value.__enter__.return_value.read.return_value = b"{}"
        client = Client()
        client.create_sandbox(templateId="tpl")
        client.suspend("guest")
        client.resume("guest")
        client.delete_sandbox("guest")
        client.delete_template("tpl")
        methods = [call.args[0].get_method() for call in open_request.call_args_list]
        self.assertEqual(methods, ["POST", "POST", "POST", "DELETE", "DELETE"])
