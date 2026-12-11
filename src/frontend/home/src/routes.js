import Datasets from './Datasets.svelte'
import Jobs from './Jobs.svelte'
import Files from './Files.svelte'
import Analyses from './Analysis.svelte'
import Projects from './Projects.svelte'
import ProjectGroups from './ProjectGroups.svelte'

const routes = {
    '/': Projects,
    '/datasets': Datasets,
    '/jobs': Jobs,
    '/projects': Projects,
    '/projectgroups': ProjectGroups,
    '/files': Files,
    '/analyses': Analyses,
}

export default routes;
