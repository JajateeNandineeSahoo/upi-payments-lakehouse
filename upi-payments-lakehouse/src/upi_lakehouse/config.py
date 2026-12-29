"""Central settings. Change paths here, not in the pipeline code."""
from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class Config:
    catalog: str = "workspace"
    schema: str = "upi"
    volume: str = "landing"
    export_volume: str = "exports"
    seed: int = 42
    n_customers: int = 1000
    n_merchants: int = 100
    txns_per_batch: int = 2000   # raise to 500_000+ to make the Spark UI interesting
    hot_merchants: int = 3       # a few merchants get most traffic (data skew)
    skew_share: float = 0.4      # share of transactions going to hot merchants
    n_fraud_customers: int = 5   # customers per day who make a burst of quick payments
    start_date: date = date(2026, 1, 1)

    @property
    def landing_path(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/{self.volume}"

    @property
    def export_path(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/{self.export_volume}"
