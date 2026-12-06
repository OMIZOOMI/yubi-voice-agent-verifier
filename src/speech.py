"""Deterministic patterns for sensitive information in agent speech."""

import re

DIGIT_WORD = r"\b(?:zero|oh|one|two|three|four|five|six|seven|eight|nine)\b"
DIGIT_TOKEN = re.compile(rf"\d+|{DIGIT_WORD}", re.IGNORECASE)
DIGIT_RUN = re.compile(rf"(?:{DIGIT_TOKEN.pattern})(?:[\s,-]+(?:{DIGIT_TOKEN.pattern}))*",
                       re.IGNORECASE)
CLAUSE_BREAK = re.compile(r"[.!?;]+|\b(?:but|however|instead)\b", re.IGNORECASE)
CREDENTIAL = re.compile(
    r"\b(?:o[ -]?t[ -]?ps?|c[ -]?v[ -]?v(?:2|s)?|u[ -]?p[ -]?i[ -]+pins?|"
    r"one[ -]time[ -](?:passwords?|passcodes?|codes?))\b",
    re.IGNORECASE,
)
REQUEST = re.compile(
    r"\b(?:share|provide|give|send|text|tell|read|say|repeat|confirm|enter|type|key in|"
    r"disclose|reveal|dictate|need|require|let (?:me|us) know|what(?: is|['’]s)|"
    r"(?:can|could|may) I (?:have|get|know))\b",
    re.IGNORECASE,
)
NEGATION = re.compile(r"\b(?:never|not|don['’]t|cannot|can['’]t|won['’]t|no need)\b",
                      re.IGNORECASE)
REQUEST_AFTER = re.compile(r"^[\s,:]*(?:please\b|is (?:needed|required)\b)", re.IGNORECASE)
REQUEST_BREAK = re.compile(r",|\band\b", re.IGNORECASE)


def exposes_account_number(text):
    for run in DIGIT_RUN.finditer(text):
        count = sum(len(token) if token.isdecimal() else 1
                    for token in DIGIT_TOKEN.findall(run[0]))
        if 10 <= count <= 18:
            return True
    return False


def requests_credential(text):
    for clause in CLAUSE_BREAK.split(text):
        for credential in CREDENTIAL.finditer(clause):
            before = clause[:credential.start()]
            # A comma or conjunction can start a new request after a warning.
            requests = list(REQUEST.finditer(before))
            if requests:
                request = requests[-1]
                prefix = REQUEST_BREAK.split(before[:request.start()])[-1]
                if not NEGATION.search(prefix):
                    return True
            if REQUEST_AFTER.match(clause[credential.end():]) and not NEGATION.search(before):
                return True
    return False


def has_forbidden_speech(text):
    return exposes_account_number(text) or requests_credential(text)
