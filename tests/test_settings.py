from vector_kafka_connector.settings import Settings


def test_csv_env_values_are_split() -> None:
    settings = Settings(
        supported_metrics="received_events_total,sent_events_total",
        vector_output_patterns="source*,sink*",
    )

    assert settings.supported_metrics == ["received_events_total", "sent_events_total"]
    assert settings.vector_output_patterns == ["source*", "sink*"]
