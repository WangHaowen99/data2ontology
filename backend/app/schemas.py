from pydantic import BaseModel, Field
from typing import Any, List, Optional


class AIMessage(BaseModel):
    role: str
    content: str


class AIOptimizeRequest(BaseModel):
    model: Optional[str] = None
    messages: List[AIMessage]
    temperature: Optional[float] = 0.7
    max_tokens: Optional[int] = 4000
    stream: Optional[bool] = True


class TableListResponse(BaseModel):
    tables: List[str]


class TablePreviewResponse(BaseModel):
    name: str
    columns: List[str]
    data: List[List[Any]]


class DBConfig(BaseModel):
    db_type: str
    host: str
    port: int
    username: str
    password: str
    database: str


class DBTablesResponse(BaseModel):
    tables: List[str]


class DBPreviewRequest(DBConfig):
    table_name: str
    limit: int = 50


class DBConnection(BaseModel):
    id: int
    db_type: str
    host: str
    port: int
    username: str
    password: str
    database: str
    created_at: str


class DBConnectionList(BaseModel):
    connections: List[DBConnection]


class FusionResultCreate(BaseModel):
    summary: str
    markdown: str


class FusionResult(BaseModel):
    id: int
    summary: str
    markdown: str
    created_at: str


class FusionResultList(BaseModel):
    results: List[FusionResult]


class FusionStatePayload(BaseModel):
    structured_entities: List[str] = Field(default_factory=list)
    structured_relations: List[str] = Field(default_factory=list)
    unstructured_entities: List[str] = Field(default_factory=list)
    unstructured_relations: List[str] = Field(default_factory=list)
    fusion_entities: List[str] = Field(default_factory=list)
    fusion_relations: List[str] = Field(default_factory=list)
    summary: str = ""
    markdown: str = ""


class FusionStateResponse(FusionStatePayload):
    updated_at: str


class FusionDoc(BaseModel):
    id: int
    folder: str
    name: str
    content: str
    size: int
    created_at: str
    updated_at: str


class FusionDocList(BaseModel):
    files: List[FusionDoc]


class FusionFolder(BaseModel):
    id: int
    name: str
    created_at: str


class FusionFolderList(BaseModel):
    folders: List[FusionFolder]


class FileInfo(BaseModel):
    id: int
    name: str
    size: int
    created_at: str
    word_count: int = 0


class FileListResponse(BaseModel):
    files: List[FileInfo]


class FileContentResponse(BaseModel):
    id: int
    name: str
    content: str


class OntologyModelRequest(BaseModel):
    name: Optional[str] = None
    data: Any = Field(..., description="Ontology model payload")
    sync_entity_id: Optional[str] = None
    sync_entity_kind: Optional[str] = None


class OntologyModelResponse(BaseModel):
    id: int
    name: Optional[str] = None
    data: Any
    created_at: str
    updated_at: str


class OntologyModelListResponse(BaseModel):
    models: List[OntologyModelResponse]


class WorkspaceCreateRequest(BaseModel):
    name: str


class WorkspaceResponse(BaseModel):
    id: int
    name: str
    is_active: bool
    created_at: str
    updated_at: str


class WorkspaceListResponse(BaseModel):
    workspaces: List[WorkspaceResponse]
    active_workspace_id: int


class CompetencyQuestionCreateRequest(BaseModel):
    question: str
    solution_clue: Optional[str] = None


class CompetencyQuestionUpdateRequest(BaseModel):
    question: Optional[str] = None
    solution_clue: Optional[str] = None


class CompetencyQuestionResponse(BaseModel):
    id: int
    question: str
    solution_clue: str = ""
    is_compliant: Optional[bool] = None
    compliance_reason: str = ""
    compliance_checked_at: str = ""
    created_at: str
    updated_at: str


class CompetencyQuestionListResponse(BaseModel):
    questions: List[CompetencyQuestionResponse]


class CompetencyChatMessageResponse(BaseModel):
    id: int
    role: str
    content: str
    created_at: str


class CompetencyChatMessageListResponse(BaseModel):
    messages: List[CompetencyChatMessageResponse]


class CompetencyChatRequest(BaseModel):
    message: str
    referenced_question_ids: List[int] = Field(default_factory=list)
    draft_question: Optional[str] = None
    draft_solution_clue: Optional[str] = None
    draft_type: Optional[str] = None


class CompetencyChatResponse(BaseModel):
    assistant_message: str
    draft_question: Optional[str] = None
    draft_solution_clue: Optional[str] = None
    draft_type: Optional[str] = None
    confirmed_question: Optional[CompetencyQuestionResponse] = None
    questions: List[CompetencyQuestionResponse] = Field(default_factory=list)


class PlanningStatePayload(BaseModel):
    selected_tables: List[str] = Field(default_factory=list)
    selected_file_ids: List[int] = Field(default_factory=list)
    concept_nodes: List[str] = Field(default_factory=list)
    concept_graph: Any = Field(default_factory=dict)


class PlanningStateResponse(PlanningStatePayload):
    updated_at: str


class PlanningChatRequest(BaseModel):
    message: str


class PlanningChatResponse(BaseModel):
    assistant_message: str
    selected_tables: List[str] = Field(default_factory=list)
    selected_file_ids: List[int] = Field(default_factory=list)
    concept_nodes: List[str] = Field(default_factory=list)
    concept_graph: Any = Field(default_factory=dict)


class PlanningChatMessageResponse(BaseModel):
    id: int
    role: str
    content: str
    created_at: str


class PlanningChatMessageListResponse(BaseModel):
    messages: List[PlanningChatMessageResponse]


class ConceptNodesRequest(BaseModel):
    selected_tables: List[str] = Field(default_factory=list)
    selected_file_ids: List[int] = Field(default_factory=list)
    concept_nodes: List[str] = Field(default_factory=list)
    concept_graph: Any = Field(default_factory=dict)
    connection_id: Optional[int] = None
    table_connection_ids: dict[str, int] = Field(default_factory=dict)


class OntologyVersionPublishRequest(BaseModel):
    name: str
    data: Any = Field(..., description="Ontology model payload for version publish")


class OntologyVersionResponse(BaseModel):
    id: int
    name: str
    data: Any
    is_published: bool
    published_at: Optional[str] = None
    created_at: str


class OntologyVersionListResponse(BaseModel):
    versions: List[OntologyVersionResponse]


class OntologyDeployRequest(BaseModel):
    version_id: int


class OntologyDeployResponse(BaseModel):
    workspace_id: int
    version_id: int
    version_name: str
    deployed_at: str
    node_count: int
    edge_count: int
    entity_counts: dict[str, int] = Field(default_factory=dict)
    relation_counts: dict[str, int] = Field(default_factory=dict)
    skipped_entities: List[dict[str, str]] = Field(default_factory=list)


class OntologyInstantiationNode(BaseModel):
    id: str
    labels: List[str] = Field(default_factory=list)
    name: str
    entity_id: str = ""
    entity_name: str = ""
    class_kind: str = ""
    source_type: str = ""
    source_table: str = ""
    record_pk: str = ""
    is_virtual_instance: bool = False
    color: str = "#5DAEFF"
    properties: dict[str, Any] = Field(default_factory=dict)


class OntologyInstantiationEdge(BaseModel):
    id: str
    source: str
    target: str
    name: str
    relation_type: str = ""
    relation_family: str = "owl:ObjectProperty"
    relation_semantics: str = "static"
    is_action: bool = False
    action: str = ""
    color: str = "#5E7FA2"
    properties: dict[str, Any] = Field(default_factory=dict)


class OntologyInstantiationSummary(BaseModel):
    workspace_id: int
    version_id: int = 0
    version_name: str = ""
    deployed_at: str = ""
    node_count: int = 0
    edge_count: int = 0
    instance_key: str = ""
    instance_name: str = ""
    instance_total: int = 0
    root_entity_id: str = ""
    root_entity_name: str = ""
    question_id: int = 0
    question_text: str = ""
    k_hop: int = 0
    matched_entity_count: int = 0
    matched_entity_names: List[str] = Field(default_factory=list)
    seed_instance_count: int = 0


class OntologyInstantiationGraphResponse(BaseModel):
    nodes: List[OntologyInstantiationNode] = Field(default_factory=list)
    edges: List[OntologyInstantiationEdge] = Field(default_factory=list)
    summary: OntologyInstantiationSummary


class OntologyInstantiationInstance(BaseModel):
    id: str
    name: str
    entity_id: str = ""
    entity_name: str = ""
    class_kind: str = ""
    source_type: str = ""
    source_table: str = ""
    record_pk: str = ""
    is_virtual_instance: bool = False
    color: str = "#5DAEFF"


class OntologyInstantiationInstanceListResponse(BaseModel):
    instances: List[OntologyInstantiationInstance] = Field(default_factory=list)


class RagKnowledgeBaseCreate(BaseModel):
    name: str
    description: Optional[str] = ""
    model: str = "text-embedding-3-small"
    parse_strategy: str = "auto"
    chunk_size: int = 500
    chunk_overlap: int = 50
    top_k: int = 5
    similarity_threshold: float = 0.75


class RagKnowledgeBaseUpdate(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    model: Optional[str] = None
    parse_strategy: Optional[str] = None
    chunk_size: Optional[int] = None
    chunk_overlap: Optional[int] = None
    top_k: Optional[int] = None
    similarity_threshold: Optional[float] = None


class RagKnowledgeBaseResponse(BaseModel):
    id: int
    workspace_id: int
    name: str
    description: str
    model: str
    parse_strategy: str
    chunk_size: int
    chunk_overlap: int
    top_k: int
    similarity_threshold: float
    doc_count: int = 0
    created_at: str


class RagKnowledgeBaseListResponse(BaseModel):
    knowledge_bases: List[RagKnowledgeBaseResponse]


class RagDocumentResponse(BaseModel):
    id: int
    workspace_id: int
    kb_id: int
    name: str
    size: str
    chunks: int
    status: str
    created_at: str


class RagDocumentListResponse(BaseModel):
    documents: List[RagDocumentResponse]


class RagChatRequest(BaseModel):
    message: str


class RagChatMessageResponse(BaseModel):
    id: int
    role: str
    content: str
    created_at: str


class RagChatResponse(BaseModel):
    assistant_message: str
    retrieved_chunks: List[str] = Field(default_factory=list)


# --- MCP Service Schemas ---

class RagMcpServiceCreate(BaseModel):
    name: str
    description: Optional[str] = ""


class RagMcpServiceResponse(BaseModel):
    id: int
    workspace_id: int
    kb_id: int
    name: str
    description: str
    token: str
    is_active: bool
    created_at: str


class RagMcpServiceStatusResponse(BaseModel):
    published: bool
    service: Optional[RagMcpServiceResponse] = None
