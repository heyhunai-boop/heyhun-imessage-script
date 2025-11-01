#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import sqlite3
import time
import subprocess
import platform
import requests
import json
import threading
from datetime import datetime, timedelta
from typing import Optional, Iterable, List, Dict
from pathlib import Path
from PIL import Image
from dotenv import load_dotenv

load_dotenv()

# Hardware detection for performance optimization
IS_M4_MAC = "arm64" in platform.machine().lower() and "M4" in subprocess.getoutput("sysctl -n machdep.cpu.brand_string 2>/dev/null")
IS_M1_MAC = "arm64" in platform.machine().lower() and any(chip in subprocess.getoutput("sysctl -n machdep.cpu.brand_string 2>/dev/null") for chip in ["M1", "M2", "M3"])

print(f"🔧 Hardware detection: M4={IS_M4_MAC}, M1-M3={IS_M1_MAC}")

# ---------- Config ----------
CONVERSATION_STARTER = "hey eve"  # Phrase that starts a new conversation
INITIAL_FETCH = 50
POLL_INTERVAL = 10  # seconds
AUTOREPLY_TEXT = "this is a test message"
TYPING_CPS = 6.0     # characters per second you want to simulate
CHATAPI_URL = os.getenv("CHATAPI_URL", "https://staging-chatapi.heyhun.com")

# Global configuration - platform identifier
PLATFORM = "imessage"  # Platform name for chat_channel_id generation
# ----------------------------

# pip install pytypedstream
try:
    import typedstream
    from typedstream.stream import TypedStreamReader
except Exception:
    typedstream = None
    TypedStreamReader = None

class iMessageReader:
    def __init__(self, initial_fetch: int = 50, poll_interval: int = 5):
        self.db_path = os.path.expanduser("~/Library/Messages/chat.db")
        self.last_message_id = 0
        self.initial_fetch = initial_fetch
        self.poll_interval = poll_interval

        # Multi-user conversation tracking
        self.active_conversations: dict = {}  # sender_id -> active status
        self.conversation_starters: set = set()  # Track who has started conversations

    # ---------- utils ----------

    @staticmethod
    def _normalize_phone(number: str) -> str:
        """
        Simple normalization: just ensure it starts with + and has digits.
        The API (chat.py) will handle full normalization with country code formatting.
        """
        s = str(number).strip()
        if s.startswith("tel:"):
            s = s[4:]
        digits = ''.join(ch for ch in s if ch.isdigit() or ch == '+')
        if digits.startswith('+'):
            return digits
        if digits.startswith('91') and len(digits) == 12:
            return '+' + digits
        if len(digits) == 10:
            return '+91' + digits
        return digits or number

    def _connect_ro(self):
        try:
            return sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
        except sqlite3.Error as e:
            print(f"Database error: {e}")
            return None

    @staticmethod
    def _apple_time_to_dt(t) -> Optional[datetime]:
        if t is None:
            return None
        try:
            t = int(t)
        except Exception:
            return None
        mac_epoch = datetime(2001, 1, 1)
        if t > 10**12:      # nanoseconds
            delta = timedelta(seconds=t / 1_000_000_000)
        elif t > 10**9:     # micro/milliseconds-ish
            delta = timedelta(seconds=t / 1_000_000)
        else:
            delta = timedelta(seconds=t)
        return mac_epoch + delta

    # ---------- attributedBody decoding ----------

    def _decode_attributed_body(self, blob: Optional[bytes]) -> Optional[str]:
        print(f"====> Decoding attributed body blob of size: {len(blob) if blob else 0}")
        if not blob or not typedstream:
            return None
        # 1) High-level unarchive
        try:
            obj = typedstream.unarchive_from_data(blob)
            if hasattr(obj, "string"):
                inner = getattr(obj, "string")
                if hasattr(inner, "value") and isinstance(inner.value, str):
                    return inner.value
                if isinstance(inner, str):
                    return inner
            if hasattr(obj, "value") and isinstance(obj.value, str):
                return obj.value
        except Exception:
            pass
        # 2) Low-level: first NSString only (avoid __kIM* metadata)
        try:
            ts = TypedStreamReader.from_data(blob)
            saw_nsstring = False
            collected = bytearray()
            for ev in ts:
                r = repr(ev)
                if not saw_nsstring and "NSString" in r:
                    saw_nsstring = True
                    continue
                if saw_nsstring:
                    if isinstance(ev, (bytes, bytearray)):
                        collected.extend(ev)
                    if "EndData" in r or "EndObject" in r:
                        break
            if collected:
                text = collected.decode("utf-8", "ignore").strip()
                cut = text.find("__kIMMessagePartAttributeName")
                if cut != -1:
                    text = text[:cut].strip()
                return text or None
        except Exception:
            return None
        return None

    # ---------- chat discovery ----------

    def _find_preferred_chat(self) -> Optional[int]:
        """
        (1) a chat that contains BOTH the phone handle and the iCloud handle
        (2) else, the most recent chat that contains the phone handle
        """
        conn = self._connect_ro()
        if not conn:
            return None
        try:
            c = conn.cursor()
            pn = self._normalize_phone(self.phone_number)
            phone_like = (f"%{self.phone_number}%", f"%{pn}%", f"%{pn.lstrip('+')}%")
            email_like = (f"%{self.other_handle}%",)

            q_both = """
            SELECT c.ROWID
            FROM chat c
            JOIN chat_handle_join chj ON c.ROWID = chj.chat_id
            JOIN handle h ON chj.handle_id = h.ROWID
            GROUP BY c.ROWID
            HAVING (MAX(h.id LIKE ?) OR MAX(h.id LIKE ?) OR MAX(h.id LIKE ?))
               AND MAX(h.id LIKE ?)
            LIMIT 1
            """
            c.execute(q_both, (*phone_like, *email_like))
            row = c.fetchone()
            if row:
                return row[0]

            q_recent_phone = """
            SELECT c.ROWID
            FROM chat c
            JOIN chat_handle_join chj ON c.ROWID = chj.chat_id
            JOIN handle h ON chj.handle_id = h.ROWID
            LEFT JOIN chat_message_join cmj ON c.ROWID = cmj.chat_id
            LEFT JOIN message m ON cmj.message_id = m.ROWID
            WHERE h.id LIKE ? OR h.id LIKE ? OR h.id LIKE ?
            GROUP BY c.ROWID
            ORDER BY COALESCE(MAX(m.date), 0) DESC
            LIMIT 1
            """
            c.execute(q_recent_phone, phone_like)
            row = c.fetchone()
            return row[0] if row else None
        finally:
            conn.close()

    # ---------- message fetch ----------

    def _select_all_new_incoming_messages(self) -> Iterable[tuple]:
        """
        Get all new incoming messages from ANY sender (not just specific phone).
        """
        conn = self._connect_ro()
        if not conn:
            return []
        try:
            c = conn.cursor()
            q = """
            SELECT
              m.ROWID,
              m.text,
              m.attributedBody,
              m.date,
              m.is_from_me,
              h.id AS sender,
              GROUP_CONCAT(a.filename) AS attachments,
              cmj.chat_id
            FROM message m
            LEFT JOIN handle h ON m.handle_id = h.ROWID
            JOIN chat_message_join cmj ON m.ROWID = cmj.message_id
            LEFT JOIN message_attachment_join maj ON maj.message_id = m.ROWID
            LEFT JOIN attachment a ON a.ROWID = maj.attachment_id
            WHERE m.ROWID > ?
              AND m.is_from_me = 0
            GROUP BY m.ROWID
            ORDER BY m.ROWID ASC
            """
            c.execute(q, (self.last_message_id,))
            rows = c.fetchall()
            # Update watermark
            if rows:
                self.last_message_id = max(r[0] for r in rows)
            return rows
        finally:
            conn.close()

    def _select_conversation_history_for_sender(self, sender_id: str) -> Iterable[tuple]:
        """
        Get conversation history for a specific sender.
        Performance optimized: M1/M2/M3 skip history loading, M4+ use full query.
        """
        # Skip conversation history loading on M1/M2/M3 for performance
        if IS_M1_MAC:
            print(f"⚡ M1/M2/M3 Mac detected - skipping conversation history for {sender_id} (performance optimization)")
            return []

        # Full conversation history loading for M4+ Macs
        print(f"🚀 M4+ Mac detected - loading full conversation history for {sender_id}")
        conn = self._connect_ro()
        if not conn:
            return []
        try:
            c = conn.cursor()
            q = """
            SELECT
              m.ROWID,
              m.text,
              m.attributedBody,
              m.date,
              m.is_from_me,
              h.id AS sender,
              GROUP_CONCAT(a.filename) AS attachments
            FROM message m
            LEFT JOIN handle h ON m.handle_id = h.ROWID
            JOIN chat_message_join cmj ON m.ROWID = cmj.message_id
            LEFT JOIN message_attachment_join maj ON maj.message_id = m.ROWID
            LEFT JOIN attachment a ON a.ROWID = maj.attachment_id
            WHERE (h.id = ? OR (m.is_from_me = 1 AND EXISTS (
                SELECT 1 FROM message m2
                LEFT JOIN handle h2 ON m2.handle_id = h2.ROWID
                JOIN chat_message_join cmj2 ON m2.ROWID = cmj2.message_id
                WHERE cmj2.chat_id = cmj.chat_id AND h2.id = ? AND m2.is_from_me = 0
            )))
            GROUP BY m.ROWID
            ORDER BY m.date DESC
            LIMIT 20
            """
            c.execute(q, (sender_id, sender_id))
            return c.fetchall()
        finally:
            conn.close()

    # ---------- Media handling ----------

    def _download_and_convert_image(self, url: str) -> Optional[str]:
        """Download image from URL, convert to JPG, and save to ~/Pictures/imsg_send."""
        import tempfile

        try:
            print(f"📥 Downloading image from {url}")

            # Create temp file for download
            temp_download = tempfile.NamedTemporaryFile(delete=False, suffix='.tmp')
            temp_download_path = temp_download.name
            temp_download.close()

            # Download file
            response = requests.get(url, timeout=30, stream=True)
            response.raise_for_status()

            # Write to temp file
            with open(temp_download_path, 'wb') as f:
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)

            download_size = os.path.getsize(temp_download_path)
            print(f"✅ Downloaded {download_size} bytes")

            # Convert to JPG using PIL
            print(f"🔄 Converting to JPG format...")

            # Open image
            img = Image.open(temp_download_path)

            # Convert RGBA to RGB if needed (handle transparency)
            if img.mode in ('RGBA', 'LA', 'P'):
                background = Image.new('RGB', img.size, (255, 255, 255))
                if img.mode == 'P':
                    img = img.convert('RGBA')
                background.paste(img, mask=img.split()[-1] if img.mode == 'RGBA' else None)
                img = background

            # Save to ~/Pictures/imsg_send directory
            pics_dir = Path.home() / "Pictures" / "imsg_send"
            pics_dir.mkdir(exist_ok=True, parents=True)

            # Create unique filename
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
            final_path = pics_dir / f"eve_image_{timestamp}.jpg"

            # Save as JPG
            img.save(str(final_path), 'JPEG', quality=95)

            # Clean up temp download
            os.remove(temp_download_path)

            jpg_size = os.path.getsize(final_path)
            print(f"✅ Saved to Pictures: {final_path} ({jpg_size} bytes)")

            return str(final_path)

        except Exception as e:
            print(f"❌ Error downloading/converting image from {url}: {e}")
            # Clean up temp file if it exists
            try:
                if 'temp_download_path' in locals() and os.path.exists(temp_download_path):
                    os.remove(temp_download_path)
            except:
                pass
            return None

    def _download_audio_file(self, url: str) -> Optional[str]:
        """Download audio file from URL and save to ~/Pictures/imsg_send."""
        import tempfile

        try:
            print(f"📥 Downloading audio from {url}")

            # Save to ~/Pictures/imsg_send directory
            pics_dir = Path.home() / "Pictures" / "imsg_send"
            pics_dir.mkdir(exist_ok=True, parents=True)

            # Create unique filename
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
            final_path = pics_dir / f"eve_audio_{timestamp}.mp3"

            # Download file
            response = requests.get(url, timeout=30, stream=True)
            response.raise_for_status()

            # Write to file
            with open(final_path, 'wb') as f:
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)

            file_size = os.path.getsize(final_path)
            print(f"✅ Downloaded audio: {final_path} ({file_size} bytes)")

            if file_size == 0:
                print(f"❌ Downloaded audio file is empty!")
                os.remove(final_path)
                return None

            return str(final_path)

        except Exception as e:
            print(f"❌ Error downloading audio from {url}: {e}")
            return None

    def _send_file_via_imessage(self, phone_digits: str, file_path: str):
        """Send file (image/audio) via iMessage using AppleScript with alias."""
        try:
            # Verify file exists and has content
            if not os.path.exists(file_path):
                print(f"❌ File does not exist: {file_path}")
                return

            file_size = os.path.getsize(file_path)
            if file_size == 0:
                print(f"❌ File is empty: {file_path}")
                os.remove(file_path)
                return

            print(f"📤 Sending file to {phone_digits}")
            print(f"   File: {file_path} ({file_size} bytes)")

            # Delay to ensure file system has flushed
            print(f"⏳ Waiting for file system to flush...")
            time.sleep(1)

            # Use alias method for better reliability
            script = f'''
            set targetBuddy to "{self._escape_as_text(phone_digits)}"
            set theFile to POSIX file "{file_path}" as alias

            tell application "Messages"
                set svc to (first service whose service type is iMessage)
                set buddyObj to buddy targetBuddy of svc
                send theFile to buddyObj
            end tell
            '''

            print(f"🚀 Executing AppleScript...")
            result = subprocess.run(["osascript", "-e", script], capture_output=True, text=True)

            if result.returncode != 0:
                print(f"❌ AppleScript error:")
                print(f"   stderr: {result.stderr}")
                print(f"   stdout: {result.stdout}")
            else:
                print(f"✅ File sent successfully!")

            # Wait before cleanup to ensure iMessage processes the file
            print(f"⏳ Waiting 3 seconds before cleanup...")
            time.sleep(3)

            # Clean up file from Pictures
            try:
                if os.path.exists(file_path):
                    os.remove(file_path)
                    print(f"🧹 Cleaned up file from Pictures")
            except Exception as cleanup_error:
                print(f"⚠️  Could not clean up file: {cleanup_error}")

        except Exception as e:
            print(f"❌ Error sending file: {e}")
            # Try to clean up on error
            try:
                if os.path.exists(file_path):
                    os.remove(file_path)
            except:
                pass

    # ---------- AppleScript senders ----------

    @staticmethod
    def _escape_as_text(s: str) -> str:
        # Escape for embedding in AppleScript literal string
        # Handle emojis and special characters properly
        escaped = s.replace("\\", "\\\\").replace('"', '\\"')
        return escaped

    def _start_typing_indicator(self, phone_digits: str):
        """
        Show typing indicator by typing 'A' after random delay (0.0-1.0 seconds).
        Runs in a separate thread.
        """
        import random

        def _type_a_after_delay():
            try:
                # Random delay between 0.0 to 1.0 seconds
                delay = random.uniform(0.0, 1.0)
                print(f"[Typing-{phone_digits}] Waiting {delay:.2f}s before showing typing indicator...")
                time.sleep(delay)

                # Open chat
                open_cmd = f"open 'imessage://{phone_digits}'"
                subprocess.run(open_cmd, shell=True, check=False)
                time.sleep(0.5)

                # Type "A"
                typing_script = '''
                tell application "Messages" to activate
                delay 0.3

                tell application "System Events"
                    tell process "Messages"
                        set frontmost to true
                        delay 0.2
                        keystroke "A"
                    end tell
                end tell
                '''
                subprocess.run(["osascript", "-e", typing_script], check=False)
                print(f"[Typing-{phone_digits}] ✓ Typing indicator shown (A)")

            except Exception as e:
                print(f"[Typing-{phone_digits}] ERROR: {e}")

        # Start thread
        thread = threading.Thread(target=_type_a_after_delay, daemon=True)
        thread.start()


    # ---------- AI integration & conversation history ----------

    def _is_reaction_or_special_message(self, content: str) -> bool:
        """Check if message is a reaction, tapback, or other special message type."""
        if not content:
            return True

        # iMessage reactions/tapbacks start with special characters or patterns
        reaction_patterns = [
            "Loved ",
            "Liked ",
            "Disliked ",
            "Laughed at ",
            "Emphasized ",
            "Questioned ",
            "Removed a heart from ",
            "Removed a like from ",
            "Removed emphasis from ",
            "Removed a question mark from ",
            "Removed a dislike from ",
            "Removed a laugh from ",
        ]

        # Check if content starts with any reaction pattern
        for pattern in reaction_patterns:
            if content.startswith(pattern):
                return True

        # Check for empty or media-only messages
        if content in ["(Media/Attachment)", "(Empty)"]:
            return True

        return False

    def _extract_message_content(self, row: tuple) -> str:
        """Extract clean message content from a row."""
        print(f"====> Extracting content from row with {len(row)} columns")
        if len(row) == 8:  # New format with chat_id
            _, text, attr_blob, _, _, _, attachments, _ = row
        else:  # Old format
            _, text, attr_blob, _, _, _, attachments = row

        content = (text or "").strip()
        if not content:
            content = self._decode_attributed_body(attr_blob) or ""
        if not content and attachments:
            content = "(Media/Attachment)"
        elif not content:
            content = "(Empty)"
        return content

    def _is_conversation_starter(self, content: str) -> bool:
        """Check if a message starts a new conversation with the configured phrase."""
        # Normalize content - remove extra spaces and convert to lowercase
        normalized_content = ' '.join(content.lower().strip().split())
        normalized_starter = CONVERSATION_STARTER.lower()

        # Check if it starts with the exact phrase
        return normalized_content.startswith(normalized_starter) and (
            len(normalized_content) == len(normalized_starter) or  # Exact match
            normalized_content[len(normalized_starter)].isspace() or  # Followed by space
            not normalized_content[len(normalized_starter)].isalpha()  # Followed by non-letter
        )

    def _process_new_user_message(self, sender_id: str, content: str, message_time: Optional[datetime] = None):
        """Process a new user message and send to API (fire-and-forget)."""
        print(f"👤 Processing message from {sender_id}: {content}")

        # Check if this is a conversation starter
        if self._is_conversation_starter(content):
            if sender_id not in self.conversation_starters:
                print(f"🎉 NEW CONVERSATION started by {sender_id}")
                self.conversation_starters.add(sender_id)
                self.active_conversations[sender_id] = True
            else:
                print(f"📱 Continuing existing conversation with {sender_id}")
        else:
            # Only process if this sender has started a conversation
            if sender_id not in self.conversation_starters:
                print(f"⏭️  Ignoring message from {sender_id} - no conversation started")
                return

        # Extract digits for messaging
        if sender_id.startswith('+'):
            digits_only = '+' + ''.join(ch for ch in sender_id if ch.isdigit())
        else:
            digits_only = sender_id

        # Start typing indicator in parallel (random 1-3s delay, then type "A")
        self._start_typing_indicator(digits_only)

        try:
            # Determine if sender_id is phone or email
            is_phone = sender_id.startswith('+') or sender_id[0].isdigit()

            # Call chat API with new v2.1 format (only current user message)
            api_payload = {
                "phone": sender_id if is_phone else None,
                "email": sender_id if not is_phone else None,
                "user_message": content,
                "platform": PLATFORM
            }

            print(f"🔄 Sending message to chat API for {sender_id}...")
            print(f"📤 Message: {content[:100]}...")

            # Fire-and-forget: Send API request without waiting for response
            # The API will send the response back via webhook
            response = requests.post(
                f"{CHATAPI_URL}/v2.1/chat/completions",
                json=api_payload,
                timeout=5  # Short timeout just to confirm API received the request
            )

            # Just check that the API accepted the request
            if response.status_code == 200:
                api_response = response.json()
                print(f"✅ API accepted request for {sender_id}")
                print(f"   Chat Channel ID: {api_response.get('chat_channel_id', 'N/A')}")
                print(f"   Message: {api_response.get('message', 'Processing...')}")
            else:
                print(f"⚠️  API returned status {response.status_code} for {sender_id}")

        except requests.exceptions.Timeout:
            # Timeout is expected for fire-and-forget - API is processing
            print(f"⏱️  API request sent for {sender_id} (processing in background)")
        except Exception as e:
            print(f"❌ Error sending to API for {sender_id}: {e}")
            # Don't send fallback - let the webhook handle retries

    # ---------- formatting & run ----------

    def _row_to_text(self, row: tuple) -> tuple[str, int]:
        """
        0:ROWID, 1:text, 2:attributedBody(BLOB), 3:date, 4:is_from_me, 5:sender, 6:attachments
        """
        msg_id, text, attr_blob, date_val, is_from_me, sender, attachments = row
        content = (text or "").strip()
        if not content:
            content = self._decode_attributed_body(attr_blob) or ""
        if not content and attachments:
            content = "(Media/Attachment)"
        elif not content:
            content = "(Empty)"
        dt = self._apple_time_to_dt(date_val)
        ts = dt.strftime("%Y-%m-%d %H:%M:%S") if dt else "unknown-time"
        direction = "Me" if is_from_me else (sender or "Unknown")
        attach_note = f"  [files: {attachments}]" if attachments else ""
        return f"[{ts}] {direction}: {content}{attach_note}", msg_id

    def initialize_multi_user_monitoring(self) -> bool:
        """Initialize for multi-user conversation monitoring."""
        print("🌟 Initializing Multi-User Eve Bot")
        print(f"🔍 Looking for conversations that start with '{CONVERSATION_STARTER}'")
        print(f"📱 Will monitor ALL incoming messages from ANY sender")

        # Set initial watermark for new messages
        conn = self._connect_ro()
        if not conn:
            return False

        try:
            c = conn.cursor()
            c.execute("SELECT MAX(ROWID) FROM message")
            row = c.fetchone()
            if row and row[0]:
                self.last_message_id = row[0]
                print(f"📊 Starting from message ID: {self.last_message_id}")

            # Find all senders who have previously started conversations
            # Look for messages that start with the conversation starter
            print(f"🔍 Scanning for existing conversations that started with '{CONVERSATION_STARTER}'...")
            q_existing = """
            SELECT DISTINCT h.id AS sender
            FROM message m
            LEFT JOIN handle h ON m.handle_id = h.ROWID
            WHERE m.is_from_me = 0
              AND (LOWER(TRIM(m.text)) LIKE ? OR LOWER(TRIM(m.text)) = ?)
            """
            starter_like = f"{CONVERSATION_STARTER.lower()}%"
            starter_exact = CONVERSATION_STARTER.lower()
            c.execute(q_existing, (starter_like, starter_exact))
            existing_senders = c.fetchall()

            for (sender_id,) in existing_senders:
                if sender_id:
                    # Validate this is actually a conversation starter, not just contains the words
                    # Get a recent message from this sender to check
                    q_check = """
                    SELECT m.text, m.attributedBody
                    FROM message m
                    LEFT JOIN handle h ON m.handle_id = h.ROWID
                    WHERE h.id = ? AND m.is_from_me = 0
                      AND (LOWER(TRIM(m.text)) LIKE ? OR LOWER(TRIM(m.text)) = ?)
                    ORDER BY m.date DESC
                    LIMIT 1
                    """
                    c.execute(q_check, (sender_id, starter_like, starter_exact))
                    check_row = c.fetchone()
                    if check_row:
                        text, attr_blob = check_row
                        content = (text or "").strip()
                        if not content:
                            content = self._decode_attributed_body(attr_blob) or ""

                        if content and self._is_conversation_starter(content):
                            self.conversation_starters.add(sender_id)
                            print(f"📝 Found existing conversation: {sender_id}")

            if self.conversation_starters:
                print(f"💬 Restored {len(self.conversation_starters)} existing conversations")
            else:
                print("💬 No existing conversations found")

        finally:
            conn.close()

        print(f"✅ Ready to receive messages! Say '{CONVERSATION_STARTER}' to start a conversation.\n")
        return True

    def monitor(self):
        print("🔄 Monitoring ALL conversations. Press Ctrl+C to stop.\n")
        try:
            while True:
                rows = self._select_all_new_incoming_messages()
                if rows:
                    print(f"\n--- 📨 New incoming messages ({len(rows)}) ---")

                    # Group messages by sender with timestamps
                    messages_by_sender = {}
                    sender_timestamps = {}
                    for row in rows:
                        if len(row) == 8:  # With chat_id
                            _, _, _, date_val, is_from_me, sender, attachments, _ = row
                        else:
                            _, _, _, date_val, is_from_me, sender, attachments = row

                        # Skip our own messages
                        if is_from_me:
                            continue

                        # Extract content and timestamp
                        content = self._extract_message_content(row)
                        dt = self._apple_time_to_dt(date_val)

                        # Skip reactions and special messages
                        if self._is_reaction_or_special_message(content):
                            print(f"⏭️  Skipping reaction/special message: {content}")
                            continue

                        # Format display
                        ts = dt.strftime("%Y-%m-%d %H:%M:%S") if dt else "unknown-time"
                        attach_note = f"  [files: {attachments}]" if attachments else ""
                        print(f"[{ts}] {sender}: {content}{attach_note}")

                        # Group by sender and track most recent timestamp
                        if sender not in messages_by_sender:
                            messages_by_sender[sender] = []
                            sender_timestamps[sender] = dt
                        else:
                            # Keep the most recent timestamp for this sender
                            if dt and (not sender_timestamps[sender] or dt > sender_timestamps[sender]):
                                sender_timestamps[sender] = dt

                        messages_by_sender[sender].append(content)

                    print("---")

                    # Process each sender's messages
                    for sender_id, user_messages in messages_by_sender.items():
                        if user_messages:
                            # Join all messages from this sender in this polling cycle with <br>
                            grouped_content = "<br>".join(user_messages)

                            # Process the grouped message with timestamp
                            self._process_new_user_message(sender_id, grouped_content, sender_timestamps[sender])

                    # Show active conversations status
                    if self.active_conversations:
                        active_count = len(self.active_conversations)
                        active_senders = list(self.active_conversations.keys())[:3]  # Show first 3
                        more_text = f" (+{active_count-3} more)" if active_count > 3 else ""
                        print(f"💬 Active conversations: {active_count} -> {active_senders}{more_text}")

                time.sleep(self.poll_interval)
        except KeyboardInterrupt:
            print("\n🛑 Stopping monitor...")
            if self.active_conversations:
                print(f"📊 Final stats: {len(self.active_conversations)} active conversations")


# ========================================
# FastAPI Application
# ========================================

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="iMessage Integration API")

class FollowUpRequest(BaseModel):
    phone: str
    status: str
    chat_channel_id: str
    should_respond: bool
    response: dict

def _send_messages_and_cleanup(phone: str, message_parts: list):
    """
    Send messages and clean up the typing indicator "A".
    1. Send first message immediately (already waited for API)
    2. For subsequent messages, wait based on character count
    3. Remove the "A" typing indicator
    """
    try:
        print(f"[Webhook-{phone}] Sending {len(message_parts)} message(s)...")

        # Step 1: Send all message parts
        for i, part in enumerate(message_parts):
            # For messages after the first, show typing indicator and wait
            if i > 0:
                # Type "A" to show typing indicator again
                print(f"[Webhook-{phone}] Showing typing indicator for message {i+1}...")

                # Open chat
                open_cmd = f"open 'imessage://{phone}'"
                subprocess.run(open_cmd, shell=True, check=False)
                time.sleep(0.3)

                # Type "A"
                typing_script = '''
                tell application "Messages" to activate
                delay 0.2

                tell application "System Events"
                    tell process "Messages"
                        set frontmost to true
                        delay 0.1
                        keystroke "A"
                    end tell
                end tell
                '''
                subprocess.run(["osascript", "-e", typing_script], check=False)

                # Wait based on character count
                typing_duration = len(part) / TYPING_CPS
                print(f"[Webhook-{phone}] Waiting {typing_duration:.2f}s for message {i+1} ({len(part)} chars)...")
                time.sleep(typing_duration)

            print(f"[Webhook-{phone}] Sending part {i+1}/{len(message_parts)}: {part[:50]}...")

            # Send via AppleScript backend
            send_script = f'''
            set targetBuddy to "{iMessageReader._escape_as_text(phone)}"
            set textMessage to "{iMessageReader._escape_as_text(part)}"
            tell application "Messages"
                set svc to (first service whose service type is iMessage)
                set theBuddy to buddy targetBuddy of svc
                send textMessage to theBuddy
            end tell
            '''
            subprocess.run(["osascript", "-e", send_script], check=False)

        print(f"[Webhook-{phone}] ✓ All messages sent")

        # Step 2: Clean up the "A" typing indicator
        time.sleep(0.3)

        # Open chat
        open_cmd = f"open 'imessage://{phone}'"
        subprocess.run(open_cmd, shell=True, check=False)
        time.sleep(0.5)

        # Remove "A"
        cleanup_script = '''
        tell application "Messages" to activate
        delay 0.3

        tell application "System Events"
            tell process "Messages"
                set frontmost to true
                delay 0.2

                -- Select all and delete
                keystroke "a" using command down
                delay 0.1
                key code 51  -- Delete key
            end tell
        end tell
        '''
        subprocess.run(["osascript", "-e", cleanup_script], check=False)
        print(f"[Webhook-{phone}] ✓ Typing indicator removed")

    except Exception as e:
        print(f"[Webhook-{phone}] ERROR: {e}")


def _cleanup_typing_indicator(phone: str):
    """Remove the typing indicator 'A' without sending any message."""
    try:
        print(f"[Cleanup-{phone}] Removing typing indicator (no response)...")

        time.sleep(0.3)

        # Open chat
        open_cmd = f"open 'imessage://{phone}'"
        subprocess.run(open_cmd, shell=True, check=False)
        time.sleep(0.5)

        # Remove "A"
        cleanup_script = '''
        tell application "Messages" to activate
        delay 0.3

        tell application "System Events"
            tell process "Messages"
                set frontmost to true
                delay 0.2

                -- Select all and delete
                keystroke "a" using command down
                delay 0.1
                key code 51  -- Delete key
            end tell
        end tell
        '''
        subprocess.run(["osascript", "-e", cleanup_script], check=False)
        print(f"[Cleanup-{phone}] ✓ Typing indicator removed")

    except Exception as e:
        print(f"[Cleanup-{phone}] ERROR: {e}")


@app.post("/imessage/send_followup")
async def send_followup(request: FollowUpRequest):
    """
    Webhook endpoint to receive messages and send them via iMessage.
    Sends messages and removes the typing indicator "A".
    If should_respond is false, only removes the typing indicator.
    """
    try:
        print(f"\n[iMessage Webhook] Received request")
        print(f"  Phone: {request.phone}")
        print(f"  Chat Channel: {request.chat_channel_id}")
        print(f"  Should Respond: {request.should_respond}")

        # Normalize phone number
        normalized_phone = iMessageReader._normalize_phone(request.phone)
        print(f"  Normalized phone: {normalized_phone}")

        # Check if we should respond
        if not request.should_respond:
            print(f"[iMessage Webhook] AI chose not to respond - cleaning up typing indicator only")

            # Just cleanup the typing indicator
            thread = threading.Thread(
                target=_cleanup_typing_indicator,
                args=(normalized_phone,),
                daemon=True
            )
            thread.start()

            return {
                "status": "success",
                "message": "No response needed - cleaned up typing indicator",
                "phone": normalized_phone
            }

        # Get the message text from response
        message_text = request.response.get("text")
        if not message_text:
            print(f"[iMessage Webhook ERROR] No message text in response")
            raise HTTPException(status_code=400, detail="No message text provided")

        # Split message by <br> tags to send as separate messages
        message_parts = message_text.split("<br>")
        message_parts = [part.strip() for part in message_parts if part.strip()]

        print(f"  Message parts: {len(message_parts)}")

        # Send messages and cleanup in a separate thread
        thread = threading.Thread(
            target=_send_messages_and_cleanup,
            args=(normalized_phone, message_parts),
            daemon=True
        )
        thread.start()

        print(f"[iMessage Webhook] ✓ Started sending for {normalized_phone}")

        # Return immediately without waiting
        return {
            "status": "success",
            "message": f"Sending {len(message_parts)} message(s) to {normalized_phone}",
            "phone": normalized_phone
        }

    except Exception as e:
        print(f"[iMessage Webhook ERROR] {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "ok", "service": "imessage-integration"}


def run_monitor():
    """Run the iMessage monitor in a separate thread"""
    reader = iMessageReader(
        initial_fetch=INITIAL_FETCH,
        poll_interval=POLL_INTERVAL,
    )

    if not os.path.exists(reader.db_path):
        print(f"iMessage database not found at {reader.db_path}")
        print("Give Full Disk Access to your terminal/venv Python; quit Messages before running.")
        return

    if typedstream is None:
        print("Warning: pytypedstream not found. Run: pip install pytypedstream")
        print("Outgoing auto-reply will still work, but decoding attributedBody may be limited.")

    if reader.initialize_multi_user_monitoring():
        reader.monitor()


def main():
    """Run both FastAPI server and iMessage monitor"""
    import threading
    import uvicorn

    print("🚀 Starting iMessage Integration Service...")
    print("   - FastAPI webhook server on port 8001")
    print("   - iMessage monitor")
    print()

    # Start iMessage monitor in a background thread
    monitor_thread = threading.Thread(target=run_monitor, daemon=True)
    monitor_thread.start()

    # Start FastAPI server (this blocks)
    uvicorn.run(app, host="0.0.0.0", port=8001, log_level="info")


if __name__ == "__main__":
    main()
