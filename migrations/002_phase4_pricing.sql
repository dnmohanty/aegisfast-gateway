INSERT INTO model_pricing (provider, model, input_cost_per_1m_usd, output_cost_per_1m_usd)
VALUES
    ('mock-primary', 'mock-fast', 0.100000, 0.200000),
    ('mock-secondary', 'mock-fast', 0.120000, 0.240000)
ON CONFLICT (provider, model) DO NOTHING;
