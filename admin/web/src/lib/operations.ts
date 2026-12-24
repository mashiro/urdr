// operations names the kinds and stages of the operations on the deployment.
import { RunningOperation_Kind as Kind, RunningOperation_Stage as Stage } from '#gen/urdr/v1/admin_pb.js';

const kinds: Record<Kind, string> = {
	[Kind.UNSPECIFIED]: 'Unknown',
	[Kind.EMISSION_CHANGE]: 'Emission change',
	[Kind.VIEW_SWITCH]: 'View switch',
	[Kind.VIEW_OMISSION]: 'View omission',
	[Kind.GROUP_HANDOVER]: 'Handover',
	[Kind.STREAM_ERASURE]: 'Erasure'
};

const stages: Record<Stage, [name: string, about: string]> = {
	[Stage.UNSPECIFIED]: ['unknown', 'A newer version of urdr runs it.'],
	[Stage.CLOSING]: ['closing', 'The affected events are closed. The cut is not known yet.'],
	[Stage.CUT]: ['cut', 'The cut is known. The reactors finish the work before it.'],
	[Stage.PREPARED]: ['prepared', 'The application compares and publishes the new generation.'],
	[Stage.RESERVED]: ['reserved', 'The update may have been left out already. Run the omission again with its ID.'],
	[Stage.FREEZING]: ['freezing', 'The reactors get no new events. Their workers finish what they have.'],
	[Stage.FROZEN]: ['frozen', 'No worker has events. What the reactors parked is copied to the ones that split off.'],
	[Stage.MOVED]: ['moved', 'Everything is copied. The reactors stand still until the operation ends.'],
	[Stage.ACTIVATED]: ['activated', 'The change is in force.'],
	[Stage.ABORTED]: ['aborted', 'Everything is as before.'],
	[Stage.PREPARING]: ['preparing', 'The stream takes no commands. Its subscribers and Views get ready. It can still be aborted.'],
	[Stage.ABORTING]: ['aborting', 'Nothing gets erased, but the stream is still closed. Call Abort again.'],
	[Stage.DECIDED]: ['decided', 'It can only be completed. Something may not be erased yet.'],
	[Stage.ERASED]: ['erased', 'The stream is gone from the Cell and its Views.']
};

export const kindName = (k: Kind): string => kinds[k] ?? kinds[Kind.UNSPECIFIED];
export const stageName = (s: Stage): string => (stages[s] ?? stages[Stage.UNSPECIFIED])[0];
export const stageAbout = (s: Stage): string => (stages[s] ?? stages[Stage.UNSPECIFIED])[1];
