// Whether it can be said yet which queues, groups and streams need you.
//
// Several reads say so: the groups, the last hour of each queue, the tenant's
// alert lines, and the feed streams, which read a queue without a group.
// Judged before the last of them, a queue could be "No reader" in red, and a
// moment later all right. So the pages and the sidebar's dot all wait for all
// of them. One that failed counts as read, and holds nothing up.
import { computed } from 'vue'
import { useFeedStore } from './feedStore'
import { useGroupsStore } from './groupsStore'
import { useQueueOpsStore } from './queueOpsStore'
import { useSettingsStore } from './settingsStore'

export function useJudged() {
  const fs = useFeedStore()
  const gs = useGroupsStore()
  const os = useQueueOpsStore()
  const ss = useSettingsStore()
  const rest = computed(() => os.lastFetched.value > 0 && ss.state.value !== 'unread' && fs.settled.value)
  return {
    /** With the groups: what is said of a queue or a group is final. */
    judged: computed(() => rest.value && gs.groups.value != null),
    /** The groups may have failed: for what says something without them. */
    settled: computed(() => rest.value && (gs.groups.value != null || !!gs.error.value)),
  }
}
