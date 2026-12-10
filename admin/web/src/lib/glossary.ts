// glossary explains the words the console uses, for the hover cards next to
// them.
export const glossary = {
	eventKey:
		'Every exported event has an opaque key containing its source database and log position. Local failures show <shard>:<seq>: the logical shard and its sequence number.',
	totalEvents:
		'The total number of stored events across all shards, or the total number of events a projection or reactor has passed across all shards.',
	behind:
		'How many stored events a projection or reactor has not passed yet. It catches up by itself unless it stopped, keeps failing or is paused.',
	lag: 'How long ago the oldest event it has not passed was stored: how far behind the present it is.',
	skipped:
		'Events it gave up on, by an operator skipping them or by urdr.Skip in a reactor. They stay listed, and can be retried.',
	projection:
		'A projection writes the events into tables that queries read. An inline one is applied with each command; a background one follows the events after they are stored.',
	background:
		'A background projection follows the events after they are stored, in its own transactions, so it can be behind. Queries can wait for it to reach an event.',
	inline:
		'An inline projection is applied in the transaction of the command that appends its events, so it is never behind; when it fails, the command fails.',
	reactor:
		'A reactor reacts to events after they are stored, to send commands or reach other systems. It retries an event until its handler succeeds.',
	workers:
		'A reactor can run with multiple shard worker groups, each handling a slice of the shards in parallel so that a slow stream does not hold the others up.',
	stopped:
		'A background projection whose handler failed stops on the event, so that it applies no event out of order. Resume it after fixing the cause, or skip the event.',
	retrying:
		'Its handler failed with an error that may pass (a reactor, or a projection answering Unavailable), so it tries the event again, waiting longer each time.',
	stream:
		'A stream is the events of one thing (a cart, an account) in order, each with a version counting up from 1. Commands append to it.',
	streamType: 'A kind of stream, holding its events in one protobuf oneof union, each case an event.',
	command:
		'A command decides on a stream’s state and appends the events it decides, or is refused. Commands are the only way events are written.',
	scheduled:
		'Commands to run later: a reactor’s timers, or commands an application scheduled. One past its time and not yet run is overdue.',
	request:
		'Work asked of the processes running the application, such as a rebuild or a retry, with who asked and how it ended. Pauses, resumes, skips and unschedules are recorded too.'
} as const;

export type Term = keyof typeof glossary;
