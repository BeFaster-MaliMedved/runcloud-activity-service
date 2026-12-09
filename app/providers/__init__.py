"""Provider registry: one instance per enabled provider, shared by the API and the worker."""

from __future__ import annotations

import httpx

from app.core.config import Settings
from app.providers.base import ActivityProvider
from app.providers.demo import DemoGarminProvider
from app.providers.garmin_personal import GarminPersonalApiProvider


def build_providers(settings: Settings, http_client: httpx.Client) -> dict[str, ActivityProvider]:
    providers: dict[str, ActivityProvider] = {}
    if "garmin_personal" in settings.enabled_providers:
        providers["garmin_personal"] = GarminPersonalApiProvider(
            base_url=settings.garmin_api_base_url,
            http_client=http_client,
            max_retries=settings.garmin_max_retries,
            page_size=settings.garmin_page_size,
        )
    if "demo" in settings.enabled_providers:
        providers["demo"] = DemoGarminProvider()
    return providers
