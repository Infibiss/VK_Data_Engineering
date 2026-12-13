#!/usr/bin/env python3
"""Separate rule-based decision backend; no downloaded model or NLTK corpus."""
from __future__ import annotations

import argparse
from html.parser import HTMLParser
import json
import math
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import time

from nltk.stem.snowball import RussianStemmer

from common import encode, log

MODEL = "regex-ru-en-v1"
STEMMER = RussianStemmer()
MAX_BODY = 4 * 1024 * 1024
TOKEN = re.compile(r"[a-zа-я]+", re.IGNORECASE)


class PlainText(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.hidden = 0

    def handle_starttag(self, tag, attrs):
        if tag in {"script", "style"}:
            self.hidden += 1
        if tag in {"p", "div", "br", "li", "h1", "h2", "h3", "tr"}:
            self.parts.append(". ")

    def handle_endtag(self, tag):
        if tag in {"script", "style"}:
            self.hidden = max(0, self.hidden - 1)
        if tag in {"p", "div", "li", "h1", "h2", "h3", "tr"}:
            self.parts.append(". ")

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)


def normalize(value):
    parser = PlainText()
    parser.feed(value)
    return re.sub(r"\s+", " ", " ".join(parser.parts)).lower().replace("ё", "е").strip()


def stems(text):
    return [STEMMER.stem(word) for word in TOKEN.findall(text)]


def stem_set(words):
    return frozenset(stems(words))


# The same stemmer processes the dictionary and the actual vacancy text.
# This covers, for example, младшего/младшим, старшего/старшим and ведущего.
GRADE_WORDS = {
    "lead": stem_set("lead teamlead тимлид ведущий"),
    "senior": stem_set("senior sr сеньор синьор старший"),
    "middle": stem_set("middle mid мидл миддл средний"),
    "junior": stem_set("junior jr джун джуниор младший начинающий"),
}
ROLE_WORDS = stem_set("разработчик программист инженер специалист аналитик developer engineer специалиста")
REMOTE = stem_set("удаленно удаленный удаленка дистанционно дистанционный remote remotely")
HYBRID = stem_set("гибрид гибридный hybrid")
OFFICE = stem_set("офис офисный onsite office")


def grade_in(text, title=False):
    words = stems(text)
    word_set = set(words)
    # A direct management role, rather than a generic mention of a manager.
    if re.search(r"\b(?:руководител[ьяеюи]|руководитель)\s+(?:групп\w*\s+)?разработ\w*", text):
        return "lead"
    for grade, aliases in GRADE_WORDS.items():
        for index, word in enumerate(words):
            if word not in aliases:
                continue
            if title:
                return grade
            # Named levels stand alone; generic Russian adjectives need a role
            # or an explicit level nearby (avoid 'средняя зарплата', etc.).
            if word not in stem_set("ведущий старший средний младший начинающий"):
                return grade
            nearby = set(words[max(0, index - 3):index + 4])
            if nearby & ROLE_WORDS or nearby & stem_set("уровень грейд позиция"):
                return grade
    return "unknown"


def negated(text, start, end):
    before = text[max(0, start - 65):start]
    after = text[end:end + 85]
    # Limit context to this clause, so 'без удаленки, работа в офисе'
    # still yields office. Negation must attach to this format mention.
    before = re.split(r"[.!?;,]", before)[-1]
    after = re.split(r"[.!?;,]", after)[0]
    if re.search(r"\b(?:без|не|нет|никакой)\s+(?:работ\w*\s+|формат\w*\s+)?$", before):
        return True
    if re.search(r"\bне\s+(?:рассматрива\w*|предлага\w*|предусматрива\w*|поддержива\w*)\s+(?:работ\w*\s+|формат\w*\s+)?$", before):
        return True
    if re.match(r"\s*(?:(?:работ\w*|формат\w*|режим\w*|вариант\w*)\s+){0,2}(?:невозмож\w*|недоступ\w*|запрещ\w*|исключ\w*|нельзя\b|не\s+(?:предусмотр\w*|возмож\w*|подход\w*|рассматрива\w*|доступ\w*|предлага\w*))", after):
        return True
    return False


def work_format_in(text):
    present = set()
    for match in TOKEN.finditer(text):
        word = STEMMER.stem(match.group())
        for label, aliases in (("гибрид", HYBRID), ("удалённо", REMOTE), ("офис", OFFICE)):
            if word in aliases and not negated(text, match.start(), match.end()):
                present.add(label)
    for pattern, label in ((r"\b(?:work\s+from\s+home|home\s+office|из\s+дома)\b", "удалённо"),
                           (r"\bon[ -]site\b", "офис")):
        for match in re.finditer(pattern, text):
            if not negated(text, match.start(), match.end()):
                present.add(label)
    return next((label for label in ("гибрид", "удалённо", "офис") if label in present), "не указано")


def decide(vacancy):
    title = normalize(vacancy["name"])
    description = normalize(vacancy["description"])
    grade = grade_in(title, title=True)
    if grade == "unknown":
        grade = grade_in(description)
    return {"grade": grade, "work_format": work_format_in(title + ". " + description), "model": MODEL}


def validate_request(value):
    if not isinstance(value, dict) or set(value) != {"name", "description", "vacancy_id"}:
        raise ValueError("Expected exactly name, description and vacancy_id")
    if type(value["vacancy_id"]) is not int:
        raise ValueError("vacancy_id must be an integer")
    if not all(isinstance(value[key], str) for key in ("name", "description")):
        raise ValueError("name and description must be strings")
    return value


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass  # Structured logs below deliberately exclude the vacancy text.

    def send_json(self, status, value):
        data = encode(value)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        self.wfile.write(data)

    def do_GET(self):
        if self.path != "/health":
            self.send_json(404, {"error": "Not found"})
            return
        self.send_json(200, {"status": "ok", "model": MODEL, "delay_seconds": self.server.delay})

    def do_POST(self):
        started = time.monotonic()
        if self.path != "/decide":
            self.send_json(404, {"error": "Not found"})
            return
        try:
            lengths = self.headers.get_all("Content-Length", [])
            if len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdigit():
                raise ValueError("One valid Content-Length header is required")
            length = int(lengths[0])
            if not 0 < length <= MAX_BODY:
                raise ValueError("Request body must be between 1 byte and 4 MiB")
            if self.headers.get("Transfer-Encoding"):
                raise ValueError("Transfer-Encoding is not supported")
            if self.headers.get_content_type() != "application/json":
                raise ValueError("Content-Type must be application/json")
            self.connection.settimeout(10)
            body = self.rfile.read(length)
            if len(body) != length:
                raise ValueError("Incomplete request body")
            vacancy = validate_request(json.loads(body.decode("utf-8")))
        except (ValueError, UnicodeError, TimeoutError, OverflowError):
            self.send_json(400, {"error": "Invalid JSON request or schema"})
            log("backend_bad_request", duration_seconds=round(time.monotonic() - started, 4))
            return
        result = decide(vacancy)
        time.sleep(self.server.delay)
        self.send_json(200, result)
        log("backend_decided", vacancy_id=vacancy["vacancy_id"], model=MODEL,
            grade=result["grade"], work_format=result["work_format"],
            duration_seconds=round(time.monotonic() - started, 4))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18770)
    parser.add_argument("--delay", type=float, default=1.0)
    args = parser.parse_args()
    if not math.isfinite(args.delay) or args.delay < 0:
        parser.error("--delay must be a finite nonnegative number")
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    server.daemon_threads = True
    server.delay = args.delay
    log("backend_started", host=args.host, port=args.port, model=MODEL, delay_seconds=args.delay)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        log("backend_stopped")


if __name__ == "__main__":
    main()
