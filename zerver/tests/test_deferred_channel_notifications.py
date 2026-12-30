from datetime import timedelta
from email.utils import parseaddr
from unittest.mock import patch

import time_machine
from django.core import mail
from django.utils.timezone import now as timezone_now

from zerver.actions.message_send import get_recipient_info
from zerver.actions.streams import do_change_subscription_property
from zerver.actions.user_settings import do_change_user_setting
from zerver.actions.user_topics import do_set_user_topic_visibility_policy
from zerver.lib.notification_data import get_channel_notifiable_message_ids
from zerver.lib.stream_topic import StreamTopicTarget
from zerver.lib.test_classes import ZulipTestCase
from zerver.models import (
    ScheduledMessageNotificationEmail,
    Stream,
    Subscription,
    UserMessage,
    UserProfile,
    UserTopic,
)
from zerver.models.scheduled_jobs import NotificationTriggers
from zerver.worker.missedmessage_emails import MissedMessageWorker
from zerver.worker.missedmessage_mobile_notifications import PushNotificationsWorker


class TestDeferredChannelNotifications(ZulipTestCase):
    def assert_channel_eligible_at_send(
        self,
        sender: UserProfile,
        recipient: UserProfile,
        channel: Stream,
        topic_name: str,
        *,
        push: bool = False,
    ) -> None:
        assert channel.recipient is not None
        info = get_recipient_info(
            realm_id=channel.realm_id,
            recipient=channel.recipient,
            sender_id=sender.id,
            stream_topic=StreamTopicTarget(channel.id, topic_name),
        )
        self.assertIn(
            recipient.id, info.stream_push_user_ids if push else info.stream_email_user_ids
        )

    def test_delivery_uses_current_channel_email_preference(self) -> None:
        cases = [
            (None, None, False, 1),
            ("enable_offline_email_notifications", None, False, 0),
            ("enable_stream_email_notifications", None, False, 0),
            ("enable_stream_email_notifications", True, False, 1),
            (None, None, True, 0),
        ]
        for disabled_setting, existing_override, disable_channel, expected_count in cases:
            with self.subTest(
                disabled_setting=disabled_setting,
                existing_override=existing_override,
                disable_channel=disable_channel,
            ):
                self.check_delivery_after_preference_change(
                    disabled_setting, existing_override, disable_channel, expected_count
                )

    def check_delivery_after_preference_change(
        self,
        disabled_setting: str | None,
        existing_override: bool | None,
        disable_channel: bool,
        expected_count: int,
    ) -> None:
        recipient = self.example_user("hamlet")
        sender = self.example_user("cordelia")
        channel_name = f"Deferred email {disabled_setting} {existing_override} {disable_channel}"
        channel = self.subscribe(sender, channel_name)
        self.subscribe(recipient, channel_name)
        subscription = Subscription.objects.get(recipient=channel.recipient, user_profile=recipient)
        if existing_override is not None:
            do_change_subscription_property(
                recipient,
                subscription,
                channel,
                "email_notifications",
                existing_override,
                acting_user=recipient,
            )
        self.assertEqual(subscription.email_notifications, existing_override)

        for setting in ("enable_offline_email_notifications", "enable_stream_email_notifications"):
            do_change_user_setting(recipient, setting, True, acting_user=recipient)

        self.assert_channel_eligible_at_send(sender, recipient, channel, "Preferences")
        message_id = self.send_stream_message(
            sender, channel_name, "Queued channel message", topic_name="Preferences"
        )
        record = UserMessage.objects.get(user_profile=recipient, message_id=message_id)
        self.assertFalse(record.flags.read)

        worker = MissedMessageWorker()
        worker.consume_single_event(
            {
                "user_profile_id": recipient.id,
                "message_id": message_id,
                "trigger": NotificationTriggers.STREAM_EMAIL,
            }
        )
        pending = ScheduledMessageNotificationEmail.objects.get(
            user_profile=recipient, message_id=message_id
        )
        self.assertEqual(pending.trigger, NotificationTriggers.STREAM_EMAIL)
        if disabled_setting is not None:
            do_change_user_setting(recipient, disabled_setting, False, acting_user=recipient)
            recipient.refresh_from_db()
            self.assertFalse(getattr(recipient, disabled_setting))
        if disable_channel:
            do_change_subscription_property(
                recipient,
                subscription,
                channel,
                "email_notifications",
                False,
                acting_user=recipient,
            )

        previous_count = len(mail.outbox)
        delivery_time = max(timezone_now(), pending.scheduled_timestamp) + timedelta(seconds=1)
        with (
            time_machine.travel(delivery_time, tick=False),
            self.captureOnCommitCallbacks(execute=True),
        ):
            worker.maybe_send_batched_emails()

        self.assertFalse(ScheduledMessageNotificationEmail.objects.filter(id=pending.id).exists())
        delivered_messages = mail.outbox[previous_count:]
        self.assert_length(delivered_messages, expected_count)
        if delivered_messages:
            _, address = parseaddr(delivered_messages[0].to[0])
            self.assertEqual(address, recipient.delivery_email)
            self.assertIn("Queued channel message", delivered_messages[0].body)

    def test_channel_opt_out_preserves_an_independent_direct_message(self) -> None:
        recipient = self.example_user("hamlet")
        sender = self.example_user("cordelia")
        channel_name = "Deferred mixed notifications"
        self.subscribe(sender, channel_name)
        self.subscribe(recipient, channel_name)
        for setting in ("enable_offline_email_notifications", "enable_stream_email_notifications"):
            do_change_user_setting(recipient, setting, True, acting_user=recipient)

        channel_message = self.send_stream_message(
            sender, channel_name, "Queued channel message", topic_name="Preferences"
        )
        kept_channel = self.subscribe(recipient, "Keep channel email")
        self.subscribe(sender, kept_channel.name)
        kept_subscription = Subscription.objects.get(
            recipient=kept_channel.recipient, user_profile=recipient
        )
        do_change_subscription_property(
            recipient,
            kept_subscription,
            kept_channel,
            "email_notifications",
            True,
            acting_user=recipient,
        )
        kept_message = self.send_stream_message(
            sender, kept_channel.name, "Keep this channel email"
        )
        direct_message = self.send_personal_message(sender, recipient, "Queued direct message")
        worker = MissedMessageWorker()
        for message_id, trigger in (
            (channel_message, NotificationTriggers.STREAM_EMAIL),
            (direct_message, NotificationTriggers.DIRECT_MESSAGE),
            (kept_message, NotificationTriggers.STREAM_EMAIL),
        ):
            worker.consume_single_event(
                {"user_profile_id": recipient.id, "message_id": message_id, "trigger": trigger}
            )

        pending = ScheduledMessageNotificationEmail.objects.filter(
            user_profile=recipient, message_id__in=(channel_message, direct_message, kept_message)
        )
        self.assert_length(pending, 3)
        due_at = max(row.scheduled_timestamp for row in pending)
        do_change_user_setting(
            recipient, "enable_stream_email_notifications", False, acting_user=recipient
        )

        previous_count = len(mail.outbox)
        with (
            time_machine.travel(max(timezone_now(), due_at) + timedelta(seconds=1), tick=False),
            self.captureOnCommitCallbacks(execute=True),
        ):
            worker.maybe_send_batched_emails()

        self.assertFalse(pending.all().exists())
        delivered = mail.outbox[previous_count:]
        self.assert_length(delivered, 2)
        bodies = "\n".join(str(email.body) for email in delivered)
        self.assertIn("Queued direct message", bodies)
        self.assertIn("Keep this channel email", bodies)
        for email in delivered:
            self.assertNotIn("Queued channel message", email.body)
            self.assertEqual(parseaddr(email.to[0])[1], recipient.delivery_email)

    def test_saved_channel_email_does_not_become_followed_topic_email(self) -> None:
        recipient = self.example_user("hamlet")
        sender = self.example_user("cordelia")
        channel = self.subscribe(recipient, "Deferred email reasons")
        self.subscribe(sender, channel.name)
        for setting in (
            "enable_offline_email_notifications",
            "enable_stream_email_notifications",
            "enable_followed_topic_email_notifications",
        ):
            do_change_user_setting(recipient, setting, True, acting_user=recipient)
        message_id = self.send_stream_message(sender, channel.name, "Queued channel message")
        worker = MissedMessageWorker()
        worker.consume_single_event(
            {
                "user_profile_id": recipient.id,
                "message_id": message_id,
                "trigger": NotificationTriggers.STREAM_EMAIL,
            }
        )
        pending = ScheduledMessageNotificationEmail.objects.get(
            user_profile=recipient, message_id=message_id
        )
        do_set_user_topic_visibility_policy(
            recipient, channel, "test", visibility_policy=UserTopic.VisibilityPolicy.FOLLOWED
        )
        do_change_user_setting(
            recipient, "enable_stream_email_notifications", False, acting_user=recipient
        )

        with (
            time_machine.travel(pending.scheduled_timestamp + timedelta(seconds=1), tick=False),
            self.captureOnCommitCallbacks(execute=True),
        ):
            worker.maybe_send_batched_emails()

        self.assertFalse(ScheduledMessageNotificationEmail.objects.filter(id=pending.id).exists())
        self.assert_length(mail.outbox, 0)

    def test_channel_push_opt_out_before_delivery(self) -> None:
        recipient = self.example_user("hamlet")
        sender = self.example_user("cordelia")
        channel_name = "Deferred channel push"
        channel = self.subscribe(recipient, channel_name)
        self.subscribe(sender, channel_name)
        for setting in ("enable_offline_push_notifications", "enable_stream_push_notifications"):
            do_change_user_setting(recipient, setting, True, acting_user=recipient)
        self.assert_channel_eligible_at_send(sender, recipient, channel, "test", push=True)
        disabled_message = self.send_stream_message(sender, channel_name, "Suppress this push")
        self.subscribe(recipient, "Keep channel push")
        self.subscribe(sender, "Keep channel push")
        kept_message = self.send_stream_message(sender, "Keep channel push", "Keep this push")

        subscription = Subscription.objects.get(
            user_profile=recipient,
            recipient=channel.recipient,
        )
        do_change_subscription_property(
            recipient,
            subscription,
            channel,
            "push_notifications",
            False,
            acting_user=recipient,
        )

        worker = PushNotificationsWorker()
        with (
            patch("zerver.lib.push_notifications.push_notifications_configured", return_value=True),
            patch(
                "zerver.lib.push_notifications.prepare_payload_and_send_push_notifications"
            ) as send_push,
        ):
            for message_id in (disabled_message, kept_message, kept_message):
                worker.consume_single_event(
                    {
                        "type": "add",
                        "user_profile_id": recipient.id,
                        "message_id": message_id,
                        "trigger": NotificationTriggers.STREAM_PUSH,
                    }
                )
        self.assertEqual(send_push.call_count, 1)
        self.assertEqual(send_push.call_args.args[0].id, recipient.id)
        self.assertFalse(
            UserMessage.objects.get(
                user_profile=recipient, message_id=disabled_message
            ).flags.active_mobile_push_notification
        )
        self.assertTrue(
            UserMessage.objects.get(
                user_profile=recipient, message_id=kept_message
            ).flags.active_mobile_push_notification
        )

    def test_channel_topic_preferences_use_one_database_query(self) -> None:
        recipient = self.example_user("hamlet")
        sender = self.example_user("cordelia")
        channel = self.subscribe(recipient, "Batched topic preferences")
        self.subscribe(sender, channel.name)
        do_change_user_setting(
            recipient, "enable_stream_email_notifications", True, acting_user=recipient
        )
        muted = self.send_stream_message(sender, channel.name, topic_name="Mute after enqueue")
        kept = self.send_stream_message(sender, channel.name, topic_name="Keep this topic")
        do_set_user_topic_visibility_policy(
            recipient,
            channel,
            "mute AFTER enqueue",
            visibility_policy=UserTopic.VisibilityPolicy.MUTED,
        )

        with self.assert_database_query_count(1):
            self.assertEqual(
                get_channel_notifiable_message_ids(recipient, [muted, kept], "email"), {kept}
            )
