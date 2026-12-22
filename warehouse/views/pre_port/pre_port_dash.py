from datetime import date, datetime, time, timedelta
from decimal import Decimal
from io import BytesIO
from typing import Any, Optional
from urllib import request
from zoneinfo import ZoneInfo

import pandas as pd
import pytz
from asgiref.sync import sync_to_async
from dateutil.relativedelta import relativedelta
from django.db import models
from django.db.models import Case, Count, Exists, F, FloatField, IntegerField, OuterRef, Q, Subquery, Sum, Value, When
from django.db.models.functions import Coalesce, TruncMonth
from django.http import FileResponse, HttpRequest, HttpResponse, JsonResponse
from django.shortcuts import redirect, render
from django.utils import timezone
from django.views import View
from office365.runtime.compat import is_absolute_url
from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from pyhanko.sign.validation.ltv import retrieve_adobe_revocation_info

from warehouse.models.container import Container
from warehouse.models.customer import Customer
from warehouse.models.offload import Offload
from warehouse.models.order import Order
from warehouse.models.packing_list import PackingList
from warehouse.models.retrieval import Retrieval
from warehouse.models.warehouse import ZemWarehouse


class PrePortDash(View):
    template_main = "pre_port/dashboard/01_pre_port_summary.html"
    template_cargo_volume_summary = "statistics/cargo_volume_summary.html"
    page_mode = None

    async def get(self, request: HttpRequest) -> HttpResponse:
        if not await self._user_authenticate(request):
            return redirect("login")
        if self.page_mode == "cargo_volume_summary":
            return await sync_to_async(self.handle_cargo_volume_summary_get)(request)
        step = request.GET.get("step", None)
        if step == "all":
            template, context = await self.handle_all_get(warehouse="all", tab="summary")
            return await sync_to_async(render)(request, template, context)
        else:
            context = {}
            return await sync_to_async(render)(
                request, self.template_terminal_dispatch, context
            )

    async def post(self, request: HttpRequest) -> HttpResponse:
        if not await self._user_authenticate(request):
            return redirect("login")
        step = request.POST.get("step", None)
        if step == "search_orders":
            warehouse = request.POST.get("warehouse")
            time_type = request.POST.get("time_type", "eta")
            start_date = request.POST.get("start_date")
            end_date = request.POST.get("end_date")
            template = ""
            context = {}

            if time_type == "eta":
                template, context = await self.handle_all_get(
                    start_date_eta=start_date,
                    end_date_eta=end_date,
                    warehouse=warehouse,
                    tab="summary",
                )
            elif time_type == "planned_release_time":
                template, context = await self.handle_all_get_planned_release_time(
                    start_date_planned_release_time=start_date,
                    end_date_planned_release_time=end_date,
                    warehouse=warehouse,
                    tab="summary",
                )

            for order in context.get("orders", []):
                # 获取关联的 retrieval 实例（注意：可能为 None，需判断）
                retrieval = getattr(order, "retrieval_id", None)
                if not retrieval:
                    continue  # 无关联retrieval，跳过

                # 1. 获取仓库和原始 UTC 时间（从 retrieval 中取）
                current_warehouse = getattr(retrieval, "retrieval_destination_area", "")
                t49_empty = getattr(retrieval, "t49_empty_returned_at", None)
                t49_pod_full = getattr(retrieval, "t49_pod_full_out_at", None)

                # 2. 转换为本地时间（调用你的时区转换函数）
                local_t49_empty = self._convert_utc_to_local(t49_empty, current_warehouse)
                local_t49_pod_full = self._convert_utc_to_local(t49_pod_full, current_warehouse)

                # 3. 直接修改 retrieval 实例的属性（模板中渲染 retrieval.xxx 时生效）
                # 注意：这是内存中修改，不会同步到数据库（仅用于页面渲染）
                setattr(retrieval, "t49_empty_returned_at", local_t49_empty)
                setattr(retrieval, "t49_pod_full_out_at", local_t49_pod_full)

            return await sync_to_async(render)(request, template, context)
        elif step == "download_eta_file":
            start_date_eta = request.POST.get("start_date_eta")
            end_date_eta = request.POST.get("end_date_eta")
            return await self.download_eta_file(
                start_date_eta, end_date_eta
            )
        elif step == "get_note_preport_dispatch":
            template, context = await self.get_note_preport_dispatch(request)
            return render(request, template, context)
        elif step == "get_retrieval_cabinet_arrangement_time":
            template, context = await self.get_retrieval_cabinet_arrangement_time(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "get_offload_at":
            template, context = await self.get_offload_at(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "batch_get_offload_at":
            template, context = await self.batch_get_offload_at(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "save_is_abnormal_state":
            template, context = await self.save_is_abnormal_state(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "get_is_abnormal_state":
            template, context = await self.get_is_abnormal_state(request)
            return await sync_to_async(render)(request, template, context)

        else:
            return await sync_to_async(render)(request, self.template_main, {})

    def _convert_utc_to_local(self, utc_time: Optional[datetime | str], warehouse: str) -> str:
        """
        将数据库的 UTC 时间（datetime 对象或字符串）转换为仓库对应时区的本地时间（自动处理夏令时）
        :param utc_time: 数据库中的 UTC 时间（datetime 对象 或 字符串，如 "2025-11-20T12:00:00Z"）
        :param warehouse: 仓库名称（retrieval_destination_area）
        :return: 格式化后的本地时间字符串（如 "2025-11-20 08:00:00"），空值返回空字符串
        """
        if not utc_time:
            return ""

        try:
            WAREHOUSE_TIMEZONES = {
                "NJ": pytz.timezone("America/New_York"),  # 新泽西（UTC-5/UTC-4）
                "SAV": pytz.timezone("America/New_York"),  # 萨凡纳（UTC-5/UTC-4）
                "LA": pytz.timezone("America/Los_Angeles"),  # 洛杉矶（UTC-8/UTC-7）
                "MO": pytz.timezone("America/Chicago"),  # 圣路易斯（UTC-6/UTC-5）
                "TX": pytz.timezone("America/Chicago"),  # 德克萨斯（UTC-6/UTC-5）
                "TH": pytz.timezone("America/Chicago"),  # 休斯顿（UTC-6/UTC-5）
                "CA": pytz.timezone("America/Los_Angeles"),  # 加州（UTC-8/UTC-7）
            }
            DEFAULT_TIMEZONE = pytz.UTC

            # 2. 处理输入类型：如果是 datetime 对象，直接使用；如果是字符串，解析为 datetime
            if isinstance(utc_time, datetime):
                # 若 datetime 无时区信息，标记为 UTC
                if not utc_time.tzinfo:
                    utc_datetime = pytz.UTC.localize(utc_time)
                else:
                    # 若已有时区，转换为 UTC（防止非 UTC 时间传入）
                    utc_datetime = utc_time.astimezone(pytz.UTC)
            else:
                # 字符串类型：兼容 "2025-11-20T12:00:00Z" 或 "2025-11-20 12:00:00" 格式
                utc_time_str = str(utc_time).replace("Z", "+00:00")
                utc_datetime = datetime.fromisoformat(utc_time_str)
                if not utc_datetime.tzinfo:
                    utc_datetime = pytz.UTC.localize(utc_datetime)

            # 3. 根据仓库匹配目标时区
            target_timezone = DEFAULT_TIMEZONE
            for warehouse_key, tz in WAREHOUSE_TIMEZONES.items():
                if warehouse_key in warehouse.upper():  # 不区分大小写模糊匹配
                    target_timezone = tz
                    break

            # 4. 转换为目标时区并格式化
            local_time = utc_datetime.astimezone(target_timezone)
            return local_time.strftime("%Y-%m-%d %H:%M:%S")

        except Exception as e:
            # 异常处理：兼容各种错误情况，避免影响整体功能
            if isinstance(utc_time, datetime):
                # 若是 datetime 对象，直接格式化为字符串返回
                return utc_time.strftime("%Y-%m-%d %H:%M:%S")
            else:
                # 若是字符串，去除时区后缀后返回（兼容 "2025-11-20 12:00:00+00:00" 格式）
                return str(utc_time).split("+")[0].strip() if utc_time else ""

    async def download_eta_file(
        self, start_date_eta, end_date_eta
    ) -> HttpResponse:
        current_date = datetime.now().date()
        start_date_eta = (
            current_date.strftime("%Y-%m-%d") if not start_date_eta else start_date_eta
        )
        end_date_eta = (
            (datetime.now().date() + timedelta(days=7)).strftime("%Y-%m-%d")
            if not end_date_eta
            else end_date_eta
        )
        customers = await sync_to_async(list)(Customer.objects.all())
        customers = {c.zem_name: c.zem_name for c in customers}
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "vessel_id",
                "container_number",
                "customer_name",
                "retrieval_id",
                "offload_id",
                "warehouse",
            )
            .filter(
                    models.Q(
                        vessel_id__vessel_eta__gte=start_date_eta,
                        vessel_id__vessel_eta__lte=end_date_eta,
                    )
                    | models.Q(eta__gte=start_date_eta, eta__lte=end_date_eta)
            )
            .values(
                "container_number__container_number",
                "customer_name__zem_code",
                "retrieval_id__retrieval_destination_area",
                "warehouse__name",
                "vessel_id__shipping_line",
                "vessel_id__vessel",
                "vessel_id__vessel_eta",
            )
        )
        df = pd.DataFrame(orders)
        # 修改列名为柜号，客户，所属仓/直送地址，具体仓库，ETA，shipping/vessel信息
        df = df.rename(
            {
                "container_number__container_number": "container",
                "customer_name__zem_code": "customer",
                "retrieval_id__retrieval_destination_area": "destination_area",
                "warehouse__name": "warehouse",
                "vessel_id__shipping_line": "shipping_line",
                "vessel_id__vessel": "vessel",
                "vessel_id__vessel_eta": "ETA",
            },
            axis=1,
        )
        response = HttpResponse(content_type="text/csv")
        response["Content-Disposition"] = f"attachment; filename=ETA_week.csv"
        df.to_csv(path_or_buf=response, index=False, encoding="utf-8-sig")
        return response

    async def save_is_abnormal_state(self, request):
        is_abnormal_state = request.POST.get("is_abnormal_state")
        container_number = request.POST.get("container_number")
        start_date_eta = request.POST.get("start_date_eta")
        end_date_eta = request.POST.get("end_date_eta")
        warehouse = request.POST.get("warehouse")
        await sync_to_async(
            lambda: Container.objects.filter(container_number=container_number).update(
                is_abnormal_state=is_abnormal_state
            )
        )()
        is_abnormal_state = request.POST.get("is_abnormal_state")
        if is_abnormal_state:
            template, context = await self.get_is_abnormal_state(request)
        else:
            template, context = await self.handle_all_get(
                start_date_eta=start_date_eta,
                end_date_eta=end_date_eta,
                tab="summary",
                warehouse=warehouse
            )
        return template, context

    async def get_is_abnormal_state(self, request: HttpRequest) -> tuple[Any, Any]:
        current_date = datetime.now().date()
        criteria = models.Q(
            cancel_notification=False,
            container_number__is_abnormal_state=True
        )


        customers = await sync_to_async(list)(Customer.objects.all())
        customers = {c.zem_name: c.zem_name for c in customers}
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "vessel_id",
                "container_number",
                "customer_name",
                "retrieval_id",
                "offload_id",
                "warehouse",
            )
            .filter(criteria)
            .annotate(
                priority=Case(
                    When(retrieval_id__empty_returned=True, then=Value(1)),
                    When(
                        offload_id__offload_at__isnull=False,
                        retrieval_id__empty_returned=False,
                        then=Value(2)
                    ),
                    When(
                        retrieval_id__actual_retrieval_timestamp__isnull=False,
                        offload_id__offload_at__isnull=True,
                        then=Value(3)
                    ),
                    default=Value(4),
                    output_field=IntegerField()
                ),
                sort_time=Case(
                    When(priority__in=[1, 2, 3], then=F('retrieval_id__actual_retrieval_timestamp')),
                    default=F('retrieval_id__target_retrieval_timestamp'),
                )
            )
            .order_by("priority", "sort_time")
        )

        # 转换回字符串格式供前端使用
        context = {
            "customers": customers,
            "orders": orders,
            "current_date": current_date,
            "tab": "summary",
            "warehouse_options": self.warehouse_options,
            "is_abnormal_state": True
        }
        return self.template_main, context

    async def handle_all_get(
            self,
            start_date_eta: str = None,
            end_date_eta: str = None,
            warehouse: str = None,
            tab: str = None,
    ) -> tuple[Any, Any]:
        current_date = datetime.now().date()
        if warehouse == "all" or warehouse =='NJ,SAV,LA,MO,TX':
            warehouse = ["NJ","SAV","LA","MO","TX"]
        elif warehouse == "NJ":
            warehouse = ["NJ"]
        elif warehouse == "SAV":
            warehouse = ["SAV"]
        elif warehouse == "LA":
            warehouse = ["LA"]
        elif warehouse == "MO":
            warehouse = ["MO"]
        elif warehouse == "TX":
            warehouse = ["TX"]

        # 首次进入时设置默认时间为当前月份
        if not start_date_eta and not end_date_eta:
            first_day_of_month = current_date.replace(day=1)
            start_date_eta = first_day_of_month.strftime("%Y-%m-%d")

            # 当前月份的最后一天
            if current_date.month == 12:
                next_month_first_day = current_date.replace(year=current_date.year + 1, month=1, day=1)
            else:
                next_month_first_day = current_date.replace(month=current_date.month + 1, day=1)
            last_day_of_month = (next_month_first_day - timedelta(days=1)).strftime("%Y-%m-%d")
            end_date_eta = last_day_of_month

        criteria = models.Q(
            cancel_notification=False,
            retrieval_id__retrieval_destination_area__in=warehouse,
        )

        # 处理ETA日期条件
        def parse_eta_date(date_str):
            if not date_str:
                return None
            date_obj = datetime.strptime(date_str, "%Y-%m-%d")
            # 转换为带时区的datetime（当天0点）
            naive_datetime = datetime.combine(date_obj, datetime.min.time())
            return timezone.make_aware(naive_datetime)  # 关键：添加时区信息

        start_eta = parse_eta_date(start_date_eta)
        end_eta = parse_eta_date(end_date_eta)

        if start_eta:
            criteria &= models.Q(vessel_id__vessel_eta__gte=start_eta) | models.Q(
                eta__gte=start_eta
            )
        if end_eta:
            # 结束日期设置为当天23:59:59
            end_eta = end_eta.replace(hour=23, minute=59, second=59)
            criteria &= models.Q(vessel_id__vessel_eta__lte=end_eta) | models.Q(
                eta__lte=end_eta
            )

        customers = await sync_to_async(list)(Customer.objects.all())
        customers = {c.zem_name: c.zem_name for c in customers}
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "vessel_id",
                "container_number",
                "customer_name",
                "retrieval_id",
                "offload_id",
                "warehouse",
            )
            .filter(criteria)
            .annotate(
                priority=Case(
                    When(retrieval_id__empty_returned=True, then=Value(1)),
                    When(
                        offload_id__offload_at__isnull=False,
                        retrieval_id__empty_returned=False,
                        then=Value(2)
                    ),
                    When(
                        retrieval_id__actual_retrieval_timestamp__isnull=False,
                        offload_id__offload_at__isnull=True,
                        then=Value(3)
                    ),
                    default=Value(4),
                    output_field=IntegerField()
                ),
                sort_time=Case(
                    When(priority__in=[1, 2, 3], then=F('retrieval_id__actual_retrieval_timestamp')),
                    default=F('retrieval_id__target_retrieval_timestamp'),
                )
            )
            .order_by("priority", "sort_time")
        )
        warehouse = ','.join(warehouse)        # 转换回字符串格式供前端使用
        context = {
            "customers": customers,
            "orders": orders,
            "start_date": start_date_eta,
            "end_date": end_date_eta,
            "current_date": current_date,
            "tab": tab,
            "time_type": "eta",
            "warehouse_options": self.warehouse_options,
            "warehouse": warehouse,
        }
        return self.template_main, context

    async def handle_all_get_planned_release_time(
            self,
            start_date_planned_release_time: str = None,
            end_date_planned_release_time: str = None,
            warehouse: str = None,
            tab: str = None,
    ) -> tuple[Any, Any]:
        current_date = datetime.now().date()

        if warehouse == "all" or warehouse =='NJ,SAV,LA,MO,TX':
            warehouse = ["NJ","SAV","LA","MO","TX"]
        elif warehouse == "NJ":
            warehouse = ["NJ"]
        elif warehouse == "SAV":
            warehouse = ["SAV"]
        elif warehouse == "LA":
            warehouse = ["LA"]
        elif warehouse == "MO":
            warehouse = ["MO"]
        elif warehouse == "TX":
            warehouse = ["TX"]

        criteria = models.Q(
            cancel_notification=False,
            retrieval_id__retrieval_destination_area__in=warehouse,
        )

        # 处理ETA日期条件
        def parse_eta_date(date_str):
            if not date_str:
                return None
            date_obj = datetime.strptime(date_str, "%Y-%m-%d")
            # 转换为带时区的datetime（当天0点）
            naive_datetime = datetime.combine(date_obj, datetime.min.time())
            return timezone.make_aware(naive_datetime)  # 关键：添加时区信息

        start_date = parse_eta_date(start_date_planned_release_time)
        end_date = parse_eta_date(end_date_planned_release_time)

        if start_date:
            criteria &= models.Q(retrieval_id__planned_release_time__gte=start_date)
        if end_date:
            # 结束日期设置为当天23:59:59
            end_eta = end_date.replace(hour=23, minute=59, second=59)
            criteria &= models.Q(retrieval_id__planned_release_time__lte=end_eta)

        customers = await sync_to_async(list)(Customer.objects.all())
        customers = {c.zem_name: c.zem_name for c in customers}
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "vessel_id",
                "container_number",
                "customer_name",
                "retrieval_id",
                "offload_id",
                "warehouse",
            )
            .filter(criteria)
            .annotate(
                priority=Case(
                    When(retrieval_id__empty_returned=True, then=Value(1)),
                    When(
                        offload_id__offload_at__isnull=False,
                        retrieval_id__empty_returned=False,
                        then=Value(2)
                    ),
                    When(
                        retrieval_id__actual_retrieval_timestamp__isnull=False,
                        offload_id__offload_at__isnull=True,
                        then=Value(3)
                    ),
                    default=Value(4),
                    output_field=IntegerField()
                ),
                sort_time=Case(
                    When(priority__in=[1, 2, 3], then=F('retrieval_id__actual_retrieval_timestamp')),
                    default=F('retrieval_id__target_retrieval_timestamp'),
                )
            )
            .order_by("priority", "sort_time")
        )
        warehouse = ','.join(warehouse)
        # 转换回字符串格式供前端使用
        context = {
            "customers": customers,
            "orders": orders,
            "start_date": start_date_planned_release_time,
            "end_date": end_date_planned_release_time,
            "current_date": current_date,
            "tab": tab,
            "time_type": "planned_release_time",
            "warehouse_options": self.warehouse_options,
            "warehouse": warehouse,
        }
        return self.template_main, context

    async def get_retrieval_cabinet_arrangement_time(self, request: HttpRequest) -> tuple[Any, Any]:
        time_str = request.POST.get("retrieval_cabinet_arrangement_time")
        retrieval_id = request.POST.get("retrieval_id")
        retrieval_obj = await Retrieval.objects.aget(retrieval_id=retrieval_id)
        warehouse = request.POST.get("warehouse")
        if time_str:
            naive_datetime = datetime.strptime(time_str, "%Y-%m-%dT%H:%M")
            aware_datetime = timezone.make_aware(naive_datetime)
            retrieval_obj.retrieval_cabinet_arrangement_time = aware_datetime
        else:
            retrieval_obj.retrieval_cabinet_arrangement_time = None
        await retrieval_obj.asave()
        start_date_eta = request.POST.get("start_date_eta", None)
        end_date_eta = request.POST.get("end_date_eta", None)
        is_abnormal_state = request.POST.get("is_abnormal_state")
        if is_abnormal_state:
            template, context = await self.get_is_abnormal_state(request)
        else:
            template, context = await self.handle_all_get(
                start_date_eta=start_date_eta,
                end_date_eta=end_date_eta,
                tab="summary",
                warehouse=warehouse,
            )
        return template, context

    async def batch_get_offload_at(self, request: HttpRequest) -> tuple[Any, Any]:
        offload_ids = request.POST.getlist("offload_ids[]")
        warehouse = request.POST.get("warehouse")
        time_str = request.POST.get("offload_at_container")
        if offload_ids:
            for offload_id in offload_ids:
                try:
                    offload_obj = await Offload.objects.aget(offload_id=offload_id)
                    if time_str:
                        naive_datetime = datetime.strptime(time_str, "%Y-%m-%dT%H:%M")
                        aware_datetime = timezone.make_aware(naive_datetime)
                        offload_obj.offload_at_container = aware_datetime
                    else:
                        offload_obj.offload_at_container = None
                    await offload_obj.asave()
                except Offload.DoesNotExist:
                    continue

        start_date_eta = request.POST.get("start_date_eta", None)
        end_date_eta = request.POST.get("end_date_eta", None)
        is_abnormal_state = request.POST.get("is_abnormal_state")
        if is_abnormal_state:
            template, context = await self.get_is_abnormal_state(request)
        else:
            template, context = await self.handle_all_get(
                start_date_eta=start_date_eta,
                end_date_eta=end_date_eta,
                tab="summary",
                warehouse=warehouse,
            )
        return template, context

    async def get_offload_at(self, request: HttpRequest) -> tuple[Any, Any]:
        time_str = request.POST.get("offload_at_container")
        offload_id = request.POST.get("offload_id")
        offload_obj = await Offload.objects.aget(offload_id=offload_id)
        warehouse = request.POST.get("warehouse")
        if time_str:
            naive_datetime = datetime.strptime(time_str, "%Y-%m-%dT%H:%M")
            aware_datetime = timezone.make_aware(naive_datetime)
            offload_obj.offload_at_container = aware_datetime
        else:
            offload_obj.offload_at_container = None
        await offload_obj.asave()
        start_date_eta = request.POST.get("start_date_eta", None)
        end_date_eta = request.POST.get("end_date_eta", None)
        is_abnormal_state = request.POST.get("is_abnormal_state")
        if is_abnormal_state:
            template, context = await self.get_is_abnormal_state(request)
        else:
            template, context = await self.handle_all_get(
                start_date_eta=start_date_eta,
                end_date_eta=end_date_eta,
                warehouse=warehouse,
                tab="summary",
            )
        return template, context

    async def get_note_preport_dispatch(self, request: HttpRequest) -> tuple[Any, Any]:
        def process_empty(value):
            if value in ['None', '']:
                return None
            return value
        note_preport_dispatch = request.POST.get("note_preport_dispatch")
        start_date_eta = process_empty(request.POST.get("start_date_eta"))  # 处理后为None
        end_date_eta = process_empty(request.POST.get("end_date_eta"))
        retrieval_id = request.POST.get("retrieval_id")
        warehouse = request.POST.get("warehouse")
        await sync_to_async(
                lambda: Retrieval.objects.filter(retrieval_id=retrieval_id).update(
                    note_preport_dispatch=note_preport_dispatch
                )
            )()
        is_abnormal_state = request.POST.get("is_abnormal_state")
        if is_abnormal_state:
            template, context = await self.get_is_abnormal_state(request)
        else:
            template, context = await self.handle_all_get(start_date_eta, end_date_eta,warehouse=warehouse,tab="summary")
        return template, context


    def handle_cargo_volume_summary_get(self, request: HttpRequest) -> HttpResponse:
        today = timezone.localdate(timezone=ZoneInfo("Asia/Shanghai"))
        start_value = request.GET.get("start_date", "").strip() or (today - relativedelta(months=2)).isoformat()
        end_value = request.GET.get("end_date", "").strip() or (today + relativedelta(months=2)).isoformat()
        warehouse = request.GET.get("warehouse", "NJ-07001").strip()
        delivery_type = request.GET.get("delivery_type", "all").strip() or "all"
        group_by = request.GET.get("group_by", "customer")
        if group_by not in ("customer", "destination"):
            group_by = "customer"
        customer_keyword = request.GET.get("customer_keyword", "").strip()
        customer_id = request.GET.get("customer_id", "").strip()
        destination_keyword = request.GET.get("destination_keyword", "").strip()
        only_unshipped = request.GET.get("only_unshipped") == "1"
        export_requested = request.GET.get("export") == "1"
        warehouse_options = [
            name for name in ZemWarehouse.objects.order_by("name").values_list("name", flat=True).distinct()
            if name and name.strip()
        ]
        has_searched = "search" in request.GET or "warehouse" in request.GET or export_requested
        context = {
            "warehouse_options": warehouse_options,
            "warehouse": warehouse,
            "delivery_type": delivery_type,
            "start_date": start_value,
            "end_date": end_value,
            "group_by": group_by,
            "customer_keyword": customer_keyword,
            "selected_customer_id": customer_id,
            "customer_options": [],
            "destination_keyword": destination_keyword,
            "only_unshipped": only_unshipped,
            "all_rows": [],
            "month_columns": [],
            "destination_colspan": 5,
            "has_searched": has_searched,
            "errors": [],
            **self._cargo_volume_summarize([]),
        }
        if has_searched:
            if not warehouse or warehouse not in warehouse_options:
                context["errors"].append("请选择有效的仓库后再查询。")
            if delivery_type not in ("all", "public", "other"):
                context["errors"].append("请选择有效的仓点类型：全选、公仓或私仓。")
            try:
                start_date = date.fromisoformat(start_value)
                end_date = date.fromisoformat(end_value)
                if start_date > end_date:
                    context["errors"].append("开始时间不能晚于结束时间。")
            except ValueError:
                context["errors"].append("日期格式不正确，请使用日期选择框填写开始时间和结束时间。")
            if not context["errors"]:
                month_columns = self._cargo_volume_month_columns(start_date, end_date)
                all_summary = self._cargo_volume_summarize(self._cargo_volume_query_rows(warehouse, start_date, end_date, delivery_type))
                all_rows = all_summary["summary_rows"]
                context["customer_options"] = [
                    {"key": str(customer["customer_id"]) if customer["customer_id"] is not None else "none",
                     "customer_name": customer["customer_name"], "total_cbm": customer["total_cbm"]}
                    for customer in all_summary["customer_groups"]
                ]
                filtered_rows = self._cargo_volume_filter_rows(all_rows, customer_keyword, destination_keyword, only_unshipped, customer_id)
                context.update(self._cargo_volume_summarize(filtered_rows, month_columns))
                context["all_rows"] = all_rows
                context["month_columns"] = month_columns
                context["destination_colspan"] = 5 + len(month_columns)
                if export_requested:
                    return self._cargo_volume_export_excel(context, filtered_rows, warehouse, start_date, end_date)
        if export_requested:
            return JsonResponse({"error": "；".join(context["errors"])}, status=400)
        context["query_scope"] = {
            "warehouse": warehouse, "start_date": start_value, "end_date": end_value,
            "delivery_type": delivery_type,
            "months": context["month_columns"],
            "can_export": has_searched and not context["errors"],
            "empty_message": "请调整查询条件后重试。" if context["errors"] else (
                "当前仓库及 ETA 范围内暂无货量数据。" if has_searched else "请选择仓库并点击查询，查看货量汇总。"
            ),
        }
        return render(request, self.template_cargo_volume_summary, context)

    @staticmethod
    def _cargo_volume_month_columns(start_date, end_date):
        columns = []
        month = start_date.replace(day=1)
        while month <= end_date:
            columns.append({"key": month.strftime("%Y-%m"), "label": f"{month.year}年{month.month}月总 CBM"})
            if month.year == end_date.year and month.month == end_date.month:
                break
            month += relativedelta(months=1)
        return columns

    def _cargo_volume_packing_lists(self, warehouse, start_date, end_date, delivery_type="all"):
        # 按项目默认时区解释 ETA 日期，包含结束日期的全天。
        tz = timezone.get_default_timezone()
        start_at = timezone.make_aware(datetime.combine(start_date, time.min), tz)
        end_at = timezone.make_aware(datetime.combine(end_date, time.max), tz)
        # 仓库条件沿用库存排约的 PackingList 分支。使用子查询，避免一个柜号
        # 存在重复订单时，关联查询把同一条装箱单的 CBM 重复累加。
        orders = Order.objects.filter(
            container_number_id=OuterRef("container_number_id"),
            retrieval_id__retrieval_destination_precise=warehouse,
            vessel_id__vessel_eta__gte=start_at,
            vessel_id__vessel_eta__lte=end_at,
        ).order_by("pk")
        packing_lists = PackingList.objects.filter(Exists(orders))
        if delivery_type != "all":
            packing_lists = packing_lists.filter(delivery_type=delivery_type)
        return (
            packing_lists.annotate(
                summary_customer_id=Subquery(orders.values("customer_name_id")[:1]),
                summary_customer_name=Subquery(orders.values("customer_name__zem_name")[:1]),
                summary_eta=Subquery(orders.values("vessel_id__vessel_eta")[:1]),
            )
        )

    def _cargo_volume_query_rows(self, warehouse, start_date, end_date, delivery_type="all"):
        return list(
            self._cargo_volume_packing_lists(warehouse, start_date, end_date, delivery_type)
            .annotate(summary_month=TruncMonth("summary_eta", tzinfo=timezone.get_default_timezone()))
            .values("summary_customer_id", "summary_customer_name", "destination", "summary_month")
            .annotate(
                total_cbm=Coalesce(Sum("cbm"), Value(0.0), output_field=FloatField()),
                shipped_cbm=Coalesce(
                    Sum("cbm", filter=Q(shipment_batch_number__shipped_at__isnull=False)),
                    Value(0.0), output_field=FloatField(),
                ),
                packinglist_count=Count("pk"),
            )
            .order_by("summary_customer_name", "summary_customer_id", "destination", "summary_month")
        )

    @staticmethod
    def _cargo_volume_summarize(rows, month_columns=()):
        customers = {}
        destinations = {}
        totals = {"total_cbm": Decimal(0), "shipped_cbm": Decimal(0), "packinglist_count": 0}
        for row in rows:
            customer_id = row["summary_customer_id"]
            customer_name = (row["summary_customer_name"] or "").strip() or "未填写客户"
            destination = (row["destination"] or "").strip() or "未填写目的地"
            total = Decimal(str(row["total_cbm"] or 0))
            shipped = Decimal(str(row["shipped_cbm"] or 0))
            monthly_cbm = row.get("monthly_cbm")
            if monthly_cbm is None:
                month = row.get("summary_month")
                monthly_cbm = {month.strftime("%Y-%m"): total} if month else {}
            count = row["packinglist_count"]
            customer = customers.setdefault(customer_id, {
                "customer_id": customer_id, "customer_name": customer_name, "total_cbm": Decimal(0),
                "shipped_cbm": Decimal(0), "destinations": {},
            })
            customer_row = customer["destinations"].setdefault(destination, {
                "destination": destination, "total_cbm": Decimal(0), "shipped_cbm": Decimal(0), "packinglist_count": 0,
            })
            destination_row = destinations.setdefault(destination, {
                "destination": destination, "customers": set(),
                "total_cbm": Decimal(0), "shipped_cbm": Decimal(0),
            })
            destination_row["customers"].add(customer_name)
            for item in (customer, customer_row, destination_row, totals):
                item["total_cbm"] += total
                item["shipped_cbm"] += shipped
                item["unshipped_cbm"] = item["total_cbm"] - item["shipped_cbm"]
                month_totals = item.setdefault("monthly_cbm", {})
                for key, value in monthly_cbm.items():
                    month_totals[key] = month_totals.get(key, Decimal(0)) + Decimal(str(value or 0))
            totals["packinglist_count"] += count
            customer_row["packinglist_count"] += count

        # 各层均按总 CBM 降序，同货量时按名称排序，保证展示顺序稳定。
        customer_groups = sorted(customers.values(), key=lambda item: (-item["total_cbm"], item["customer_name"].casefold()))
        for customer in customer_groups:
            customer["destinations"] = sorted(customer["destinations"].values(), key=lambda item: (-item["total_cbm"], item["destination"].casefold()))
        destination_rows = sorted(destinations.values(), key=lambda item: (-item["total_cbm"], item["destination"].casefold()))
        for row in destination_rows:
            row["customer_names"] = "、".join(sorted(row.pop("customers"), key=str.casefold))
            row["monthly_values"] = [row["monthly_cbm"].get(month["key"], Decimal(0)) for month in month_columns]
        totals.setdefault("unshipped_cbm", Decimal(0))
        totals.setdefault("monthly_cbm", {})
        totals["monthly_values"] = [totals["monthly_cbm"].get(month["key"], Decimal(0)) for month in month_columns]
        totals["customer_count"] = len(customers)
        totals["destination_count"] = len(destinations)
        summary_rows = [
            {"summary_customer_id": customer["customer_id"], "summary_customer_name": customer["customer_name"], **row}
            for customer in customer_groups for row in customer["destinations"]
        ]
        return {"customer_groups": customer_groups, "destination_rows": destination_rows, "totals": totals, "summary_rows": summary_rows}

    @staticmethod
    def _cargo_volume_filter_rows(rows, customer_keyword, destination_keyword, only_unshipped, customer_id=""):
        customer_keyword = customer_keyword.strip().lower()
        destination_keyword = destination_keyword.strip().lower()
        return [
            row for row in rows
            if customer_keyword in row["summary_customer_name"].lower()
            and (not customer_id or (str(row["summary_customer_id"]) if row["summary_customer_id"] is not None else "none") == customer_id)
            and destination_keyword in row["destination"].lower()
            and (not only_unshipped or row["unshipped_cbm"] > 0)
        ]

    def _cargo_volume_export_excel(self, context, filtered_rows, warehouse, start_date, end_date):
        workbook = Workbook(write_only=True)
        header_fill = PatternFill("solid", fgColor="34495E")
        total_fill = PatternFill("solid", fgColor="EAF0F7")
        body_font = Font(name="微软雅黑", size=10, color="2C3E50")

        def append_row(sheet, values, numeric_columns=(), *, header=False, total=False):
            cells = []
            for index, value in enumerate(values, 1):
                if isinstance(value, datetime):
                    value = value.replace(tzinfo=None)
                if isinstance(value, str):
                    value = ILLEGAL_CHARACTERS_RE.sub("", value)[:32767]
                cell = WriteOnlyCell(sheet, value=value)
                if isinstance(value, str):
                    cell.data_type = "s"
                cell.font = Font(name="微软雅黑", size=10, bold=True, color="FFFFFF") if header else (
                    Font(name="微软雅黑", size=10, bold=True, color="2C3E50") if total else body_font
                )
                cell.alignment = Alignment(vertical="center", horizontal="right" if index in numeric_columns else "left", wrap_text=True)
                if header or total:
                    cell.fill = header_fill if header else total_fill
                if index in numeric_columns and not header:
                    cell.number_format = "0.000"
                elif isinstance(value, datetime):
                    cell.number_format = "yyyy/mm/dd hh:mm:ss"
                cells.append(cell)
            sheet.append(cells)

        def make_sheet(name, headers, widths):
            sheet = workbook.create_sheet(name)
            sheet.freeze_panes = "A2"
            sheet.sheet_view.showGridLines = False
            for index, width in enumerate(widths, 1):
                sheet.column_dimensions[get_column_letter(index)].width = width
            sheet.row_dimensions[1].height = 30
            append_row(sheet, headers, header=True)
            return sheet

        headers = ["客户", "目的地", "总 CBM", "已出库 CBM", "未出库 CBM"]
        customer_sheet = make_sheet("客户目的地汇总", headers, [28, 26, 18, 18, 18])
        customer_count = 1
        for customer in context["customer_groups"]:
            for row in customer["destinations"]:
                append_row(customer_sheet, [customer["customer_name"], row["destination"], row["total_cbm"], row["shipped_cbm"], row["unshipped_cbm"]], (3, 4, 5))
                customer_count += 1
        customer_sheet.auto_filter.ref = f"A1:E{customer_count}"

        month_columns = context["month_columns"]
        destination_numeric_columns = tuple(range(3, 6 + len(month_columns)))
        destination_sheet = make_sheet(
            "目的地汇总", ["目的地", "客户", *headers[2:], *(month["label"] for month in month_columns)],
            [26, 55, 18, 18, 18, *([24] * len(month_columns))],
        )
        for row in context["destination_rows"]:
            append_row(destination_sheet, [row["destination"], row["customer_names"], row["total_cbm"], row["shipped_cbm"], row["unshipped_cbm"], *row["monthly_values"]], destination_numeric_columns)
        destination_last_column = get_column_letter(5 + len(month_columns))
        destination_sheet.auto_filter.ref = f"A1:{destination_last_column}{len(context['destination_rows']) + 1}"
        totals = context["totals"]
        total_values = ["合计", "", totals["total_cbm"], totals["shipped_cbm"], totals["unshipped_cbm"]]
        append_row(customer_sheet, total_values, (3, 4, 5), total=True)
        append_row(destination_sheet, [*total_values, *totals["monthly_values"]], destination_numeric_columns, total=True)

        detail_sheet = make_sheet(
            "装箱单明细",
            ["客户", "柜号", "目的地", "ETA", "CBM", "出库状态", "出库时间", "预约批次", "派送方式", "派送类型", "唛头", "FBA", "REF", "PackingList ID"],
            [28, 22, 26, 23, 16, 14, 23, 28, 20, 16, 35, 35, 35, 18],
        )
        selected = {(row["summary_customer_id"], row["destination"]) for row in filtered_rows}
        detail_count = 1
        if selected:
            details = self._cargo_volume_packing_lists(warehouse, start_date, end_date, context["delivery_type"]).values(
                "pk", "summary_customer_id", "summary_customer_name", "summary_eta",
                "container_number__container_number", "destination", "cbm", "delivery_method", "delivery_type",
                "shipping_mark", "fba_id", "ref_id", "shipment_batch_number__shipment_batch_number", "shipment_batch_number__shipped_at",
            ).order_by("summary_customer_name", "destination", "pk")
            for item in details.iterator(chunk_size=2000):
                destination = (item["destination"] or "").strip() or "未填写目的地"
                if (item["summary_customer_id"], destination) not in selected:
                    continue
                shipped_at = item["shipment_batch_number__shipped_at"]
                append_row(detail_sheet, [
                    (item["summary_customer_name"] or "").strip() or "未填写客户",
                    item["container_number__container_number"], destination, item["summary_eta"], item["cbm"] or 0,
                    "已出库" if shipped_at is not None else "未出库", shipped_at,
                    item["shipment_batch_number__shipment_batch_number"], item["delivery_method"], item["delivery_type"],
                    item["shipping_mark"], item["fba_id"], item["ref_id"], item["pk"],
                ], (5,))
                detail_count += 1
        detail_sheet.auto_filter.ref = f"A1:N{detail_count}"
        buffer = BytesIO()
        workbook.save(buffer)
        buffer.seek(0)
        filename = f"货量汇总-{warehouse}-{start_date:%Y%m%d}-{end_date:%Y%m%d}.xlsx"
        return FileResponse(buffer, as_attachment=True, filename=filename, content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")

    async def _user_authenticate(self, request: HttpRequest):
        if await sync_to_async(lambda: request.user.is_authenticated)():
            return True
        return False

    warehouse_options = {
        "所有仓库": "all",
        "NJ": "NJ",
        "SAV": "SAV",
        "LA": "LA",
        "MO": "MO",
        "TX": "TX",
    }
