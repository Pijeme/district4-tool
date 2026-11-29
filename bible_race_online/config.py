"""Local configuration. Gameplay does not depend on external services."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent
ANIMALS = ('donkey', 'eagle', 'dove', 'lion', 'lamb', 'camel', 'deer', 'ant')
POSES = ('idle', 'turning', 'running', 'happy', 'sad', 'surprised', 'frozen')
MATCH_SECONDS = 1800
POWERUP_SECONDS = 5
MIN_PLAYERS = 2
MAX_PLAYERS = 8
DEFAULT_QUESTION_MODE = 'pastor'
QUESTION_MODES = {
    'new_believers': ('Beginner',),
    'sunday_school_teacher': ('Beginner', 'Intermediate', 'Advanced'),
    'pastor': (),  # An empty difficulty filter includes the entire enabled bank.
}
DEFAULTS = {
    'question_seconds': 20, 'reveal_seconds': 3, 'animation_speed': 1.0,
    'fullscreen': False, 'display_scale': 1.0, 'categories': [],
    'difficulties': [], 'port': 8765, 'advertised_ip': '',
    'network_mode': 'auto',
}
