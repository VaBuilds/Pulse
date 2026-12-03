"""Unit tests for the email consumer. Redis, Postgres and SES are mocked, so
these run without docker-compose:

    pip install -r lambda/email-consumer/requirements.txt
    python -m unittest discover lambda/email-consumer
"""

import json
import unittest
from unittest import mock

import handler


def sqs_event(payload: dict, receive_count: int = 1, message_id: str = "msg-1") -> dict:
    """Build a Lambda SQS event whose body is an SNS envelope, as in production."""
    envelope = {"Type": "Notification", "Message": json.dumps(payload)}
    return {
        "Records": [
            {
                "messageId": message_id,
                "body": json.dumps(envelope),
                "attributes": {"ApproximateReceiveCount": str(receive_count)},
            }
        ]
    }


def email_payload(**overrides) -> dict:
    payload = {
        "jobId": "job-1",
        "channel": "EMAIL",
        "recipientEmail": "user@example.com",
        "subject": "Welcome",
        "body": "Hello from Pulse",
    }
    payload.update(overrides)
    return payload


class HandlerTest(unittest.TestCase):
    def setUp(self):
        self.claim = mock.patch.object(handler, "try_claim", return_value=True).start()
        self.release = mock.patch.object(handler, "release_claim").start()
        self.record = mock.patch.object(handler, "record_delivery_attempt").start()
        self.addCleanup(mock.patch.stopall)

    def test_delivers_and_records_success(self):
        with mock.patch.object(handler, "send_email", return_value="ses-1"):
            result = handler.handler(sqs_event(email_payload()), None)

        self.assertEqual(result, {"batchItemFailures": []})
        self.record.assert_called_once_with("job-1", "EMAIL", 1, success=True, ses_message_id="ses-1")

    def test_duplicate_delivery_is_skipped(self):
        self.claim.return_value = False
        with mock.patch.object(handler, "send_email") as send:
            result = handler.handler(sqs_event(email_payload()), None)

        send.assert_not_called()
        self.assertEqual(result, {"batchItemFailures": []})

    def test_non_email_message_is_skipped(self):
        with mock.patch.object(handler, "send_email") as send:
            result = handler.handler(sqs_event(email_payload(channel="SMS")), None)

        send.assert_not_called()
        self.claim.assert_not_called()
        self.assertEqual(result, {"batchItemFailures": []})

    def test_send_failure_releases_claim_and_is_retried(self):
        with mock.patch.object(handler, "send_email", side_effect=RuntimeError("SES down")):
            result = handler.handler(sqs_event(email_payload()), None)

        self.assertEqual(result, {"batchItemFailures": [{"itemIdentifier": "msg-1"}]})
        self.release.assert_called_once_with("job-1", "EMAIL")
        self.assertFalse(self.record.call_args.kwargs["final"])

    def test_last_attempt_marks_job_failed(self):
        with mock.patch.object(handler, "send_email", side_effect=RuntimeError("SES down")):
            handler.handler(sqs_event(email_payload(), receive_count=handler.MAX_RECEIVE_COUNT), None)

        self.assertTrue(self.record.call_args.kwargs["final"])

    def test_missing_recipient_is_not_retried(self):
        result = handler.handler(sqs_event(email_payload(recipientEmail="")), None)

        self.assertEqual(result, {"batchItemFailures": []})
        self.release.assert_not_called()
        self.assertTrue(self.record.call_args.kwargs["final"])
        self.assertFalse(self.record.call_args.kwargs["success"])

    def test_one_bad_message_does_not_fail_the_batch(self):
        good = sqs_event(email_payload(jobId="job-good"), message_id="good")["Records"]
        bad = sqs_event(email_payload(jobId="job-bad"), message_id="bad")["Records"]

        def send(notification):
            if notification["jobId"] == "job-bad":
                raise RuntimeError("timeout")
            return "ses-1"

        with mock.patch.object(handler, "send_email", side_effect=send):
            result = handler.handler({"Records": good + bad}, None)

        self.assertEqual(result, {"batchItemFailures": [{"itemIdentifier": "bad"}]})


class SendEmailTest(unittest.TestCase):
    def test_sends_plain_text_email_and_returns_message_id(self):
        ses = mock.MagicMock()
        ses.send_email.return_value = {"MessageId": "ses-42"}

        with mock.patch.object(handler, "get_ses", return_value=ses):
            message_id = handler.send_email(email_payload(recipientEmail=" user@example.com "))

        self.assertEqual(message_id, "ses-42")
        kwargs = ses.send_email.call_args.kwargs
        self.assertEqual(kwargs["Destination"], {"ToAddresses": ["user@example.com"]})
        self.assertEqual(kwargs["Message"]["Subject"]["Data"], "Welcome")
        self.assertEqual(kwargs["Message"]["Body"]["Text"]["Data"], "Hello from Pulse")

    def test_blank_subject_gets_placeholder(self):
        ses = mock.MagicMock()
        ses.send_email.return_value = {"MessageId": "ses-1"}

        with mock.patch.object(handler, "get_ses", return_value=ses):
            handler.send_email(email_payload(subject=None))

        self.assertEqual(ses.send_email.call_args.kwargs["Message"]["Subject"]["Data"], "(no subject)")

    def test_missing_recipient_raises_permanent_error(self):
        with mock.patch.object(handler, "get_ses") as get_ses:
            with self.assertRaises(handler.PermanentSendError):
                handler.send_email(email_payload(recipientEmail=None))

        get_ses.assert_not_called()


class ParseNotificationTest(unittest.TestCase):
    def test_unwraps_sns_envelope(self):
        body = json.dumps({"Type": "Notification", "Message": json.dumps({"jobId": "j1"})})
        self.assertEqual(handler.parse_notification(body), {"jobId": "j1"})


if __name__ == "__main__":
    unittest.main()
