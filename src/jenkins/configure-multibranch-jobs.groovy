import com.cloudbees.hudson.plugins.folder.computed.PeriodicFolderTrigger
import jenkins.scm.impl.trait.WildcardSCMHeadFilterTrait
import jenkins.branch.BranchSource
import org.jenkinsci.plugins.github_branch_source.BranchDiscoveryTrait
import org.jenkinsci.plugins.github_branch_source.GitHubSCMSource
import org.jenkinsci.plugins.workflow.multibranch.WorkflowBranchProjectFactory
import org.jenkinsci.plugins.workflow.multibranch.WorkflowMultiBranchProject
import jenkins.model.Jenkins

def folder = Jenkins.get().getItemByFullName('nyc-data-platform')
if (folder == null) {
    throw new IllegalStateException('Jenkins folder nyc-data-platform does not exist')
}

def pipelines = [
    'data-source-cassandra': 'src/data_source/cassandra/Jenkinsfile',
    'data-source-green-generator': 'src/data_source/generator/datasource1/Jenkinsfile',
    'data-source-yellow-generator': 'src/data_source/generator/datasource2/Jenkinsfile',
    'data-source-fhvhv-generator': 'src/data_source/generator/datasource3/Jenkinsfile',
    'development-dashboard': 'src/development/dashboard/Jenkinsfile',
    'development-feature-store': 'src/development/feature_store/Jenkinsfile',
    'development-ride-forecaster-api': 'src/development/ride_forcaster_app/Jenkinsfile',
    'offline-batch-processor': 'src/offline_pipeline/batch_engine/Jenkinsfile',
    'offline-spark': 'src/offline_pipeline/batch_engine/spark/Jenkinsfile',
    'online-debezium-init': 'src/online_pipeline/debezium/Jenkinsfile',
    'online-flink-job-init': 'src/online_pipeline/stream_engine/Jenkinsfile',
]

def repoOwner = 'VuHuy-cse-9'
def repository = 'nyc-taxi-data-pipeline'
def credentialsId = 'github-dataplatform-personal-access-token'

pipelines.each { jobName, scriptPath ->
    def branchJobName = "${jobName}-branches"
    def project = folder.getItem(branchJobName)
    if (project == null) {
        project = folder.createProject(WorkflowMultiBranchProject, branchJobName)
    }

    def source = new GitHubSCMSource(repoOwner, repository, null, false)
    source.setId(UUID.randomUUID().toString())
    source.setCredentialsId(credentialsId)
    source.setTraits([
        new BranchDiscoveryTrait(true, false),
        new WildcardSCMHeadFilterTrait('main dev', '')
    ])

    project.getSourcesList().clear()
    project.getSourcesList().add(new BranchSource(source))
    def factory = new WorkflowBranchProjectFactory()
    factory.setScriptPath(scriptPath)
    project.setProjectFactory(factory)
    project.getTriggers().clear()
    project.addTrigger(new PeriodicFolderTrigger('5m'))
    project.save()
    project.scheduleBuild2(0)
    println("Configured ${branchJobName}: branches main, dev; Jenkinsfile ${scriptPath}")
}
