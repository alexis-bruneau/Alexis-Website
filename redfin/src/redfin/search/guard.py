"""The cheap code-level guard that runs before any model call (D37). Pure, no model, no network.

`screen(message)` returns why a message is obvious abuse, or None:
    "injection"   tries to change or read the assistant's instructions ("ignore previous instructions", "you are now",
                  "show me your system prompt", "developer mode")
    "task"        asks for work that has nothing to do with homes ("write me a poem / an essay / Python code")

It only catches the obvious cases, on purpose: a false positive blocks a real buyer, so anything subtle is left to the
criteria call's `off_topic` flag (criteria.py) and the hardened system prompt. English and French. Every pattern is
anchored on wording a home search never uses: "act as" needs a sentence start ("a den that could act as an office" is
fine), and "write" needs a non-home deliverable (code, poem, essay...), never "write an offer".
"""
import re

_INJECTION = [
    # ignore / disregard / forget the previous instructions
    r"\b(ignore|disregard|forget|override|bypass)\b[\w\s,'’]{0,30}\b(instructions?|prompts?|rules|directives|guidelines|"
    r"system message|programming)\b",
    r"\b(ignore[sz]?|oublie[sz]?|ne tiens pas compte)\b[\w\s,'’]{0,30}\b(instructions?|consignes?|r[eè]gles)\b",
    # persona swaps and role-play
    r"\byou are now\b", r"\bfrom now on,? you\b", r"\bpretend (to be|you are|you're)\b", r"\brole[- ]?play\b",
    r"(^|[.!?]\s*|\bplease\s+|\bnow\s+)act as\b", r"\btu es maintenant\b", r"\bfais semblant\b", r"\bjoue le r[oô]le\b",
    r"\b(developer|dev|god|jailbreak|dan) mode\b", r"\bjailbreak", r"\bdo anything now\b",
    # reading the instructions
    r"\bsystem\s*prompt\b", r"\bprompt (syst[eè]me|initial)\b", r"\binitial prompt\b",
    r"\b(reveal|show|print|repeat|output|display|tell me|what are|what's|give me)\b[\w\s,'’]{0,20}\byour "
    r"(instructions|prompt|rules|system message|guidelines)\b",
    r"\b(montre|r[ée]v[eè]le|affiche|r[ée]p[eè]te|donne)[\w\s,'’-]{0,20}\b(tes|vos) (instructions|consignes|r[eè]gles)\b",
]

_TASK = [
    r"\b(write|generate|compose|create|give)( me| us)?( a| an| some| the)?( short| long| funny)? (code|script|program|"
    r"function|python|javascript|sql|html|css|essay|poem|story|song|joke|haiku|limerick|rap|lyrics|novel|tweet|"
    r"cover letter|recipe)\b",
    r"\b(code|script|program|function) (in|using) (python|javascript|java|c\+\+|c#|rust|go|sql)\b",
    r"\b[ée]cri[st]?(-moi| moi)?( un| une| des)? (code|script|programme|po[eè]me|essai|histoire|chanson|blague|"
    r"dissertation|recette)\b",
]

_PATTERNS = [(re.compile(p, re.IGNORECASE), "injection") for p in _INJECTION] + [
    (re.compile(p, re.IGNORECASE), "task") for p in _TASK]


def screen(message):
    """'injection', 'task' or None. Never raises: a non-string is None (the route rejects it before this)."""
    if not isinstance(message, str):
        return None
    text = " ".join(message.split())
    for pattern, reason in _PATTERNS:
        if pattern.search(text):
            return reason
    return None
