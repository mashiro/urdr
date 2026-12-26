// glossary explains the words the console uses, for the hover cards next to
// them.
export const glossary = {
	position:
		'The opaque identity of an event, including its source database. Copy all of it to look up the event.',
	totalEvents:
		'The total number of stored events across all shards, whether or not a reactor has passed them.',
	behind:
		'How many stored events a reactor has not passed yet. It catches up by itself unless it stopped, keeps failing or is paused.',
	lag: 'How long ago the oldest event it has not passed was stored: how far behind the present it is.',
	parked:
		'Streams with an event that failed, or that waits for a View or a later release. Their later events wait in order while the reactor goes on with the other streams.',
	reactor:
		'A reactor reacts to events after they are stored, to send commands or reach other systems. It retries an event until its handler succeeds.',
	workers:
		'A reactor can run with multiple shard worker groups, each handling a slice of the shards in parallel so that a slow stream does not hold the others up.',
	stopped:
		'An older worker stopped after a handler failed.',
	retrying:
		'The reactor retries failed events with increasing delays.',
	stream:
		'A stream is the events of one thing (a cart, an account) in order, each with a version counting up from 1. Commands append to it.',
	streamType: 'A kind of stream, holding its events in one protobuf oneof union, each case an event.',
	command:
		'A command decides on a stream’s state and appends the events it decides, or is refused. Commands are the only way events are written.',
	scheduled:
		'Commands to run later: timers that event handlers set, or commands an application scheduled. One past its time and not yet run is overdue.',
	audit:
		'FoundationDB lets the Cell deliver events only for a while after a check of the whole log. A stale audit starts again with the next pull. A damaged log stops the Cell until it is restored.',
	ledger:
		'Evidence that a restore needs, kept outside of every backup. The Cell refuses or fails the work that needs one while it is not there.',
	oldest: 'The oldest event that the reactor has not passed, or that waits in a parked stream.',
	fullShards:
		'Shards with as many parked streams as the reactor allows (WithMaxParked). The next failure there stops the shard.',
	unknownSends:
		'Tracked sends without a recorded decision, with those on their way. The destination can have accepted one that takes long.',
	operatorSkips:
		'Events that an operator skipped and that the reactor has passed. What it gave up on by itself does not count.'
} as const;

export type Term = keyof typeof glossary;
