"""Website clickstream event generator."""

from __future__ import annotations

import random
import uuid
from datetime import datetime

from producer.schemas.events import ClickstreamEvent

PAGES = [
    "/", "/products", "/products/{id}", "/cart", "/checkout",
    "/account", "/account/orders", "/search", "/blog", "/blog/{slug}",
    "/about", "/contact", "/faq", "/deals", "/categories/{cat}",
]

BROWSERS = ["Chrome", "Firefox", "Safari", "Edge", "Opera"]
BROWSER_WEIGHTS = [0.45, 0.15, 0.25, 0.10, 0.05]
OS_LIST = ["Windows", "macOS", "Linux", "iOS", "Android"]
ACTIONS = ["page_view", "click", "scroll", "form_submit", "hover", "search"]
ACTION_WEIGHTS = [0.35, 0.25, 0.20, 0.08, 0.07, 0.05]
ELEMENT_IDS = [
    "btn-buy", "btn-cart", "nav-menu", "search-bar", "footer-link",
    "hero-banner", "product-card", "filter-sidebar", "sort-dropdown",
    "newsletter-signup", "review-section", "share-button",
]
REFERRERS = [
    "https://google.com/search?q=...",
    "https://facebook.com",
    "https://twitter.com",
    "https://instagram.com",
    None, None, None,  # Direct traffic
]

VIEWPORTS = [
    (1920, 1080), (1440, 900), (1366, 768),
    (375, 812), (414, 896), (768, 1024),
]


class ClickstreamGenerator:
    """Generates realistic website clickstream events.

    Simulates user navigation patterns including page views, clicks,
    scrolls, and form submissions with realistic browser distributions.
    """

    def __init__(self, num_users: int = 2000) -> None:
        self.user_pool = [f"visitor_{i:06d}" for i in range(num_users)]
        self.active_sessions: dict[str, str] = {}
        self.user_journeys: dict[str, list[str]] = {}

    def _get_session(self, user_id: str) -> str:
        """Get or create a browsing session."""
        if user_id not in self.active_sessions or random.random() < 0.03:
            self.active_sessions[user_id] = str(uuid.uuid4())[:8]
            self.user_journeys[user_id] = ["/"]
        return self.active_sessions[user_id]

    def _get_next_page(self, user_id: str) -> str:
        """Simulate realistic page navigation."""
        journey = self.user_journeys.get(user_id, ["/"])
        current = journey[-1] if journey else "/"

        # Higher chance of going deeper in the funnel
        if current == "/" and random.random() < 0.7:
            next_page = random.choice(["/products", "/deals", "/search"])
        elif "/products" in current and random.random() < 0.5:
            next_page = f"/products/{random.randint(1, 500)}"
        elif "/products/" in current and random.random() < 0.4:
            next_page = "/cart"
        elif current == "/cart" and random.random() < 0.6:
            next_page = "/checkout"
        else:
            template = random.choice(PAGES)
            next_page = template.replace("{id}", str(random.randint(1, 500)))
            next_page = next_page.replace("{slug}", f"post-{random.randint(1, 100)}")
            next_page = next_page.replace("{cat}", random.choice(["electronics", "clothing", "home"]))

        journey.append(next_page)
        if len(journey) > 20:
            journey.pop(0)
        self.user_journeys[user_id] = journey
        return next_page

    def generate(self) -> ClickstreamEvent:
        """Generate a single clickstream event.

        Returns:
            ClickstreamEvent: A validated clickstream event.
        """
        user_id = random.choice(self.user_pool)
        session_id = self._get_session(user_id)
        page_url = self._get_next_page(user_id)
        action = random.choices(ACTIONS, weights=ACTION_WEIGHTS, k=1)[0]
        viewport = random.choice(VIEWPORTS)
        is_mobile = viewport[0] < 500
        browser = random.choices(BROWSERS, weights=BROWSER_WEIGHTS, k=1)[0]

        return ClickstreamEvent(
            source="web-analytics",
            user_id=user_id,
            session_id=session_id,
            page_url=f"https://store.example.com{page_url}",
            referrer_url=random.choice(REFERRERS),
            action=action,
            element_id=random.choice(ELEMENT_IDS) if action in ("click", "hover") else None,
            duration_ms=random.randint(100, 30000) if action == "page_view" else random.randint(50, 2000),
            viewport_width=viewport[0],
            viewport_height=viewport[1],
            browser=browser,
            os=random.choice(OS_LIST),
            is_mobile=is_mobile,
            timestamp=datetime.utcnow(),
        )

    def generate_batch(self, size: int = 50) -> list[ClickstreamEvent]:
        """Generate a batch of clickstream events.

        Args:
            size: Number of events to generate.

        Returns:
            List of validated clickstream events.
        """
        return [self.generate() for _ in range(size)]
