"""E-commerce transaction event generator."""

from __future__ import annotations

import random
import uuid
from datetime import datetime

from producer.schemas.events import EcommerceEvent

CATEGORIES: list[dict[str, list[str]]] = [
    {"category": "Electronics", "products": ["Laptop", "Smartphone", "Tablet", "Headphones", "Smart Watch"]},
    {"category": "Clothing", "products": ["T-Shirt", "Jeans", "Sneakers", "Jacket", "Dress"]},
    {"category": "Home & Garden", "products": ["Desk Lamp", "Plant Pot", "Throw Pillow", "Wall Art", "Rug"]},
    {"category": "Books", "products": ["Fiction Novel", "Tech Manual", "Cookbook", "Biography", "Self-Help"]},
    {"category": "Sports", "products": ["Yoga Mat", "Running Shoes", "Dumbbell Set", "Water Bottle", "Fitness Tracker"]},
]

ACTIONS = ["view", "add_to_cart", "purchase", "remove_from_cart", "wishlist", "refund"]
ACTION_WEIGHTS = [0.40, 0.25, 0.15, 0.10, 0.07, 0.03]
DEVICES = ["desktop", "mobile", "tablet"]
COUNTRIES = ["US", "UK", "DE", "FR", "JP", "IN", "BR", "CA", "AU", "KR"]
PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "apple_pay", "google_pay"]

PRICE_RANGES: dict[str, tuple[float, float]] = {
    "Electronics": (49.99, 1999.99),
    "Clothing": (19.99, 299.99),
    "Home & Garden": (9.99, 499.99),
    "Books": (5.99, 49.99),
    "Sports": (14.99, 399.99),
}


class EcommerceGenerator:
    """Generates realistic e-commerce transaction events.

    Simulates user browsing and purchasing behavior with weighted
    action probabilities and category-specific price ranges.
    """

    def __init__(self, num_users: int = 1000) -> None:
        self.user_pool = [f"user_{i:06d}" for i in range(num_users)]
        self.active_sessions: dict[str, str] = {}

    def _get_session(self, user_id: str) -> str:
        """Get or create a session for a user."""
        if user_id not in self.active_sessions or random.random() < 0.05:
            self.active_sessions[user_id] = str(uuid.uuid4())[:8]
        return self.active_sessions[user_id]

    def generate(self) -> EcommerceEvent:
        """Generate a single e-commerce event.

        Returns:
            EcommerceEvent: A validated e-commerce transaction event.
        """
        user_id = random.choice(self.user_pool)
        session_id = self._get_session(user_id)
        category_data = random.choice(CATEGORIES)
        category = category_data["category"]
        product = random.choice(category_data["products"])
        action = random.choices(ACTIONS, weights=ACTION_WEIGHTS, k=1)[0]

        price_min, price_max = PRICE_RANGES[category]
        price = round(random.uniform(price_min, price_max), 2)

        payment = random.choice(PAYMENT_METHODS) if action == "purchase" else None

        return EcommerceEvent(
            source="ecommerce-store",
            user_id=user_id,
            session_id=session_id,
            action=action,
            product_id=f"prod_{category[:3].lower()}_{random.randint(1000, 9999)}",
            product_category=category,
            product_name=product,
            price=price,
            quantity=random.randint(1, 5) if action == "purchase" else 1,
            payment_method=payment,
            device_type=random.choice(DEVICES),
            country=random.choice(COUNTRIES),
            timestamp=datetime.utcnow(),
        )

    def generate_batch(self, size: int = 50) -> list[EcommerceEvent]:
        """Generate a batch of e-commerce events.

        Args:
            size: Number of events to generate.

        Returns:
            List of validated e-commerce events.
        """
        return [self.generate() for _ in range(size)]
