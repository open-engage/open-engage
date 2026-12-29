export interface OverviewSeriesBucket {
    start: string;
    delivered: number;
    engaged: number | null;
}

export interface OverviewChannel {
    channel: string;
    label: string;
    sent: number;
    delivered: number;
    failed: number;
    engaged: number | null;
    opened?: number | null;
    clicked?: number | null;
    telemetry_available: boolean;
    review_href: string;
}

export interface TopJourney {
    journey_id: string;
    name: string;
    version: number;
    status?: string | null;
    entered: number;
    converted: number;
    conversion_rate: number | null;
}

export interface OverviewMetrics {
    range: string;
    start: string;
    end: string;
    previous_start: string;
    total_profiles: number;
    new_profiles: number;
    previous_new_profiles: number;
    messages_sent: number;
    previous_messages_sent: number;
    telemetry_available: boolean;
    series: OverviewSeriesBucket[];
    profile_series?: number[];
    journey_entered_series?: number[];
    conversion_series?: number[];
    channels: OverviewChannel[];
    active_journeys: number | null;
    paused_journeys?: number | null;
    entered_current: number | null;
    entered_previous: number | null;
    conversions_current: number | null;
    conversions_previous: number | null;
    conversion_rate: number | null;
    previous_conversion_rate: number | null;
    conversion_rate_delta: number | null;
    journeys_unavailable: boolean;
    top_journeys: TopJourney[];
}
