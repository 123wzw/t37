from datetime import datetime, timezone
from typing import Optional

from pydantic import BaseModel, Field


class SelectorRule(BaseModel):
    field_name: str = Field(..., description="提取字段名称")
    selector_type: str = Field(..., description="选择器类型: xpath / css")
    selector_value: str = Field(..., description="选择器表达式")
    attribute: Optional[str] = Field(None, description="提取属性名，None 表示提取文本")


class HeaderTemplate(BaseModel):
    key: str
    value: str


class GrayscaleRule(BaseModel):
    ip_ranges: list[str] = Field(
        default_factory=list,
        description="灰度 IP 段列表，CIDR 格式，如 10.0.1.0/24",
    )
    node_tags: list[str] = Field(
        default_factory=list, description="灰度节点标签列表"
    )


class RuleCreate(BaseModel):
    name: str = Field(..., description="规则名称")
    site: str = Field(..., description="目标站点域名")
    version: int = Field(1, description="规则版本号")
    selectors: list[SelectorRule] = Field(default_factory=list)
    headers: list[HeaderTemplate] = Field(default_factory=list)
    request_template: Optional[dict] = Field(
        None, description="请求模板(url, method, params 等)"
    )
    grayscale: Optional[GrayscaleRule] = Field(
        None, description="灰度发布配置，None 表示全量发布"
    )
    enabled: bool = Field(True)


class RuleUpdate(BaseModel):
    name: Optional[str] = None
    site: Optional[str] = None
    version: Optional[int] = None
    selectors: Optional[list[SelectorRule]] = None
    headers: Optional[list[HeaderTemplate]] = None
    request_template: Optional[dict] = None
    grayscale: Optional[GrayscaleRule] = None
    enabled: Optional[bool] = None


class RuleOut(BaseModel):
    id: str = Field(alias="_id")
    name: str
    site: str
    version: int
    selectors: list[SelectorRule]
    headers: list[HeaderTemplate]
    request_template: Optional[dict]
    grayscale: Optional[GrayscaleRule]
    enabled: bool
    created_at: datetime
    updated_at: datetime

    model_config = {"populate_by_name": True}


class NodeRegister(BaseModel):
    node_id: str = Field(..., description="节点唯一标识")
    ip: str = Field(..., description="节点 IP 地址")
    tags: list[str] = Field(default_factory=list, description="节点标签")


class NodeHeartbeat(BaseModel):
    node_id: str
    ip: str


class NodeOut(BaseModel):
    node_id: str
    ip: str
    tags: list[str]
    last_heartbeat: datetime
    status: str = Field("online", description="online / offline")


class StatusReport(BaseModel):
    node_id: str
    rule_id: str
    task_count: int = Field(0, description="累计抓取任务数")
    success_count: int = Field(0, description="成功数")
    fail_count: int = Field(0, description="失败数")
    last_error: Optional[str] = None
    timestamp: Optional[datetime] = None


class ConfigEvent(BaseModel):
    event_type: str = Field(..., description="事件类型: create / update / delete / proxy_strategy")
    rule_id: str = Field(..., description="规则 ID（代理策略事件时为空字符串）")
    site: str = Field(..., description="目标站点")
    version: int = Field(..., description="规则版本（代理策略事件时为策略版本）")
    data: dict = Field(default_factory=dict, description="变更内容/代理策略详情")
    timestamp: str = Field(..., description="事件时间")
    stream_id: Optional[str] = Field(None, description="Redis Stream 消息 ID，用于断线重连")


class BanReport(BaseModel):
    node_id: str = Field(..., description="上报节点 ID")
    site: str = Field(..., description="被封禁的目标站点")
    ban_type: str = Field(..., description="封禁类型: 403 / captcha / other")
    http_status: int = Field(..., description="HTTP 状态码")
    target_url: str = Field(..., description="触发封禁的 URL")
    ip_used: str = Field(..., description="节点使用的出口 IP")
    user_agent: str = Field(..., description="请求时使用的 User-Agent")
    captcha_screenshot_url: Optional[str] = Field(None, description="验证码截图 URL（ban_type=captcha 时必填）")
    response_body: Optional[str] = Field(None, description="响应体片段，用于分析")
    timestamp: Optional[datetime] = Field(None, description="上报时间")


class BanPattern(BaseModel):
    pattern_type: str = Field(..., description="封禁规律类型: ip / ua / site / combo")
    target: str = Field(..., description="封禁目标，如具体 IP / UA 指纹 / 站点")
    ban_count: int = Field(0, description="封禁次数")
    first_seen: datetime
    last_seen: datetime
    avg_recovery_seconds: int = Field(0, description="平均恢复时间(秒)")


class ProxyServer(BaseModel):
    host: str = Field(..., description="代理服务器地址")
    port: int = Field(..., description="代理端口")
    protocol: str = Field("http", description="代理协议: http / https / socks5")
    username: Optional[str] = None
    password: Optional[str] = None
    weight: int = Field(10, description="使用权重，数值越高使用概率越大")
    region: Optional[str] = Field(None, description="代理地区")


class ProxyStrategy(BaseModel):
    id: str = Field(alias="_id", default="")
    site: str = Field(..., description="适用站点，* 表示全局")
    strategy_type: str = Field(..., description="策略类型: round_robin / weighted_random / sticky_session / per_request")
    rotation_interval_seconds: int = Field(60, description="轮换间隔秒数")
    max_requests_per_proxy: int = Field(100, description="单代理最大请求数")
    ban_cooldown_seconds: int = Field(600, description="封禁后冷却时间")
    proxies: list[ProxyServer] = Field(default_factory=list)
    banned_proxies: list[str] = Field(default_factory=list, description="被封禁的代理 host")
    version: int = Field(1, description="策略版本")
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    model_config = {"populate_by_name": True}


class BanAnalysisOut(BaseModel):
    site: str
    total_bans: int = 0
    ip_bans: list[dict] = Field(default_factory=list)
    ua_bans: list[dict] = Field(default_factory=list)
    patterns: list[BanPattern] = Field(default_factory=list)
    recommended_strategy: Optional[ProxyStrategy] = None
    generated_at: datetime


class StatusOut(BaseModel):
    id: str = Field(alias="_id")
    node_id: str
    rule_id: str
    task_count: int
    success_count: int
    fail_count: int
    last_error: Optional[str]
    timestamp: datetime

    model_config = {"populate_by_name": True}
