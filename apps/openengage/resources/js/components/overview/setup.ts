export type Milestone = 'profile' | 'event' | 'segment' | 'audience_ready' | 'journey' | 'activation';
export type SetupTrack = 'data' | 'activation';

export interface SetupProgress {
    profile: boolean;
    event: boolean;
    segment: boolean;
    audience_ready: boolean;
    journey: boolean;
    journey_published: boolean;
    activation: boolean;
    connector_ready?: boolean;
    destination_ready?: boolean;
    first_delivery?: boolean;
    segment_pending?: boolean;
    segment_failed?: boolean;
}

export interface SetupAccess {
    canImport: boolean;
    canManage: boolean;
    role: string | null;
}

export interface Step {
    id: Milestone;
    track: SetupTrack;
    title: string;
    description: string;
    href: string;
    action: string;
    done: boolean;
}

export function setupSteps(status: SetupProgress | null, access: SetupAccess) {
    if (!status) return null;
    const raw = status as unknown as Record<string, unknown>;
    const { canImport, canManage, role } = access;
    const doneSegment = Boolean(raw.segment);
    const segmentPending = Boolean(raw.segment_pending);
    const segmentFailed = Boolean(raw.segment_failed);
    const doneAudienceReady = raw.audience_ready === undefined ? doneSegment : Boolean(raw.audience_ready);
    const hasDraftJourney = Boolean(raw.journey);
    const doneJourney = raw.journey_published === undefined ? hasDraftJourney : Boolean(raw.journey_published);
    const doneActivation = Boolean(raw.activation);
    const connectorReady = Boolean(raw.connector_ready);
    const destinationReady = Boolean(raw.destination_ready);
    const firstDelivery = Boolean(raw.first_delivery);

    const steps: Step[] = [
        {
            id: 'profile',
            track: 'data',
            done: Boolean(raw.profile),
            title: 'Add a customer profile',
            description: raw.profile
                ? 'You have an active profile. Check its attributes and consent before building an audience.'
                : canImport
                  ? 'Start with a CSV or NDJSON file. Map identifiers and attributes, then check the dry run before importing.'
                  : 'Ask someone with import access to bring in a customer list, or connect your app to send events.',
            href: raw.profile ? '/profiles' : canImport ? '/imports?create=1' : '/integrations',
            action: raw.profile ? 'View profiles' : canImport ? 'Import profiles' : 'Browse integrations',
        },
        {
            id: 'event',
            track: 'data',
            done: Boolean(raw.event),
            title: 'Track an event',
            description: raw.event
                ? 'Events are present within your retention window. Open a profile to check its activity timeline.'
                : role === 'owner'
                  ? 'Issue a key with only ingest:write. Use it from your server to send an event with a stable message ID.'
                  : 'Ask an owner for an ingest:write key. Have your developer send an event from your server or SDK.',
            href: raw.event ? '/profiles' : role === 'owner' ? '/usage?tab=keys' : '/integrations',
            action: raw.event ? 'Inspect activity' : role === 'owner' ? 'Manage API keys' : 'Explore sources',
        },
        {
            id: 'segment',
            track: 'data',
            done: doneSegment,
            title: 'Build an audience',
            description: doneSegment
                ? 'An audience is saved. Wait for membership to finish and make sure it has members before syncing.'
                : canManage
                  ? 'Create a dynamic segment, freeze a snapshot, or start a CSV list, then preview matches before saving.'
                  : 'A teammate with authoring access can create an audience. You can inspect saved audiences here.',
            href: doneSegment || !canManage ? '/segments' : '/segments/new',
            action: doneSegment || !canManage ? 'View audiences' : 'Build an audience',
        },
        {
            id: 'audience_ready',
            track: 'data',
            done: doneAudienceReady,
            title: 'Get an audience ready',
            description: doneAudienceReady
                ? 'A saved audience finished building and has at least one member ready for a journey or sync.'
                : segmentPending
                  ? 'Your audience is still building membership. Check its status and wait for a ready count.'
                  : segmentFailed
                    ? 'The latest audience calculation failed. Open the audience to see the error and retry.'
                    : canManage
                      ? 'Open an audience and confirm it has a ready member count and at least one member. Draft or still-building audiences cannot sync yet.'
                      : 'Ask a teammate with authoring access to finish an audience; a ready audience needs at least one member.',
            href: '/segments',
            action: doneAudienceReady
                ? 'Review audiences'
                : doneSegment
                  ? 'Check audience status'
                  : canManage
                    ? 'Build an audience'
                    : 'View audiences',
        },
        {
            id: 'journey',
            track: 'activation',
            done: doneJourney,
            title: 'Publish a journey',
            description: doneJourney
                ? 'A journey is published and active. Draft edits do not affect the live version until you publish again.'
                : hasDraftJourney
                  ? 'A draft journey exists but is not published yet. Validate and publish it when it is ready.'
                  : canManage
                    ? 'Create a journey as a draft, then validate and publish it. A draft is not live.'
                    : 'Ask a teammate with authoring access to publish a journey. You can review journeys here.',
            href: doneJourney || !canManage ? '/journeys' : '/journeys?create=1',
            action: doneJourney
                ? 'View journeys'
                : hasDraftJourney || !canManage
                  ? 'Review journeys'
                  : 'New journey',
        },
        {
            id: 'activation',
            track: 'activation',
            done: doneActivation,
            title: 'Connect and test a sending path',
            description: doneActivation
                ? firstDelivery
                    ? 'A delivery has been recorded. Review delivery logs to confirm provider acceptance.'
                    : connectorReady
                      ? 'An active tested connector flow is ready. Watch Sync runs for provider outcomes.'
                      : 'A destination test succeeded. Watch delivery logs for new events.'
                : canManage
                  ? 'Connect a provider flow or webhook destination and run its test, or confirm a first delivery. Configured credentials are not proof of sending.'
                  : 'Ask an owner or administrator to connect and test a sending path. Configured credentials are not proof of sending.',
            href: '/integrations',
            action: doneActivation ? 'Review delivery' : canManage ? 'Connect a sending path' : 'View integrations',
        },
    ];
    return {
        steps,
        completed: steps.filter((step) => step.done).length,
        next: steps.find((step) => !step.done)?.id,
    };
}
