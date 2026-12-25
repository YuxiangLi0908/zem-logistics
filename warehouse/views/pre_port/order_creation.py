import json
import os
import random
import re
import string
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone,date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Dict
from django.db.models import Count, FloatField, IntegerField
from django.db.models.functions import Coalesce, Cast, Round 
from itertools import zip_longest

import chardet
import numpy as np
import pandas as pd
import pytz
from asgiref.sync import sync_to_async
from django.core.exceptions import ObjectDoesNotExist
from django.db import models, transaction
from django.db.models import Sum
from django.http import Http404, HttpRequest, HttpResponse, JsonResponse
from django.shortcuts import redirect, render
from django.utils.dateparse import parse_date
from django.utils import timezone
from django.views import View
from simple_history.utils import bulk_create_with_history, bulk_update_with_history

from warehouse.forms.upload_file import UploadFileForm
from warehouse.utils.packing_list_export import export_order_packing_list
from warehouse.utils.packing_list_import import (
    can_import_packing_list, replace_packing_list, validate_packing_list_import,
)
from warehouse.models.container import Container
from warehouse.models.container_pickup_carrier import ContainerPickupCarrier
from warehouse.models.customer import Customer
from warehouse.models.fee_detail import FeeDetail
from warehouse.models.offload import Offload
from warehouse.models.order import Order
from warehouse.models.packing_list import PackingList
from warehouse.models.pallet import Pallet
from warehouse.models.po_check_eta import PoCheckEtaSeven
from warehouse.models.quotation_master import QuotationMaster
from warehouse.models.retrieval import Retrieval
from warehouse.models.system_parameter import SystemParameter
from warehouse.models.vessel import Vessel
from warehouse.models.warehouse import ZemWarehouse
from warehouse.utils.constants import (
    ADDITIONAL_CONTAINER,
    DELIVERY_METHOD_CODE,
    DELIVERY_METHOD_OPTIONS,
    PACKING_LIST_TEMP_COL_MAPPING,
    SHIPPING_LINE_OPTIONS,
)
from warehouse.views.export_file import export_do
from warehouse.utils.shipment_binding_utils import ShipmentBindingPermission
from django.http import HttpResponseForbidden


class OrderCreation(View):
    template_order_create_base = (
        "pre_port/create_order/02_base_order_creation_status.html"
    )
    template_repeat_t49_all = (
        "pre_port/repeat_t49_all/repeat_t49_all.html"
    )
    template_repeat_all = (
        "pre_port/repeat_t49_all/repeat_all.html"
    )
    template_peer_pallet_create_base = (
        "pre_port/create_order/base_peer_pallet_creation.html"
    )
    template_peer_pallet_create_base_other = (
        "pre_port/create_order/base_peer_pallet_creation_other.html"
    )
    template_order_create_supplement = "pre_port/create_order/03_order_creation.html"
    template_create_warehouse_get = "pre_port/create_order/create_warehouse_get.html"
    template_order_create_supplement_pl_tab = (
        "pre_port/create_order/03_order_creation_packing_list_tab.html"
    )
    template_order_list = "order_management/order_list.html"
    template_order_details = "order_management/order_details.html"
    template_order_details_pl = "order_management/order_details_pl_tab.html"
    order_type = {"": "", "转运": "转运", "直送": "直送", "转运组合": "转运组合"}
    area = {"NJ": "NJ", "SAV": "SAV", "LA": "LA", "MO": "MO", "TX": "TX"}
    container_type = {
        "": "",
        "40HQ/GP": "40HQ/GP",
        "45HQ/GP": "45HQ/GP",
        "20GP": "20GP",
        "53HQ": "53HQ",
    }
    peer_customer = {
        'Vinmax': 'Vinmax',
        'OGR': 'OGR',
        'ARM': 'ARM',
        'X-HUB': 'X-HUB',
        'OL': 'OL',
        'Icejue': 'Icejue',
        'JH': 'JH',
        '新元':'新元',
        '义乌大鲸':'义乌大鲸',
        '国惠': '国惠',
        'ALLWAYS': 'ALLWAYS',
    }

    async def get(self, request: HttpRequest) -> HttpResponse:
        if not await self._user_authenticate(request):
            return redirect("login")
        step = request.GET.get("step", None)
        print(f"GET step: {step}")
        if step == "all":
            template, context = await self.handle_order_basic_info_get()
            return await sync_to_async(render)(request, template, context)
        if step == "repeat_t49_all":
            template, context = await self.repeat_t49_all()
            return await sync_to_async(render)(request, template, context)
        elif step == "repeat_all":
            template, context = await self.repeat_all()
            return await sync_to_async(render)(request, template, context)
        elif step == "create_warehouse_get":
            template, context = await self.create_warehouse_get()
            return await sync_to_async(render)(request, template, context)
        elif step == "container_info_supplement":
            template, context = await self.handle_order_supplemental_info_get(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "order_management_list":
            template, context = await self.handle_order_management_list_get()
            return await sync_to_async(render)(request, template, context)
        elif step == "order_management_container":
            template, context = await self.handle_order_management_container_get(
                request
            )
            return await sync_to_async(render)(request, template, context)
        elif step == "peer_po_creation":
            if not await sync_to_async(ShipmentBindingPermission.has_public_permission)(request.user):
                return HttpResponseForbidden("你没有公仓权限创建同行的po!")
            context = {}
            template, context = await self.handle_peer_po_creation(request,context)
            return await sync_to_async(render)(request, template, context)
        elif step == "peer_po_creation_other":
            if not await sync_to_async(ShipmentBindingPermission.has_other_permission)(request.user):
                return HttpResponseForbidden("你没有私仓权限创建同行的po!") 
            context = {}
            template, context = await self.handle_peer_po_creation_other(request,context)
            return await sync_to_async(render)(request, template, context)
        else:
            raise ValueError(f"{request.POST}")

    async def post(self, request: HttpRequest) -> HttpResponse:
        if not await self._user_authenticate(request):
            return redirect("login")
        step = request.POST.get("step", None)
        print(f"POST step: {step}")
        if step == "create_order_basic":
            template, context = await self.handle_create_order_basic_post(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "create_order_basic_v1":
            template, context = await self.handle_create_order_basic_post_v1(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "update_order_basic_info":
            template, context = await self.handle_update_order_basic_info_post(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "update_order_shipping_info":
            template, context = await self.handle_update_order_shipping_info_post(
                request
            )
            return await sync_to_async(render)(request, template, context)
        elif step == "update_order_packing_list_info":
            template, context = await self.handle_update_order_packing_list_info_post(
                request
            )
            return await sync_to_async(render)(request, template, context)
        elif step == "update_order_packing_list_info_v1":
            template, context = await self.handle_update_order_packing_list_info_post_v1(
                request
            )
            return await sync_to_async(render)(request, template, context)

        elif step == "add_warehouse":
            return await self.add_warehouse(request)

        elif step == "delete_warehouse":
            return await self.delete_warehouse(request)

        elif step == "add_supplier":
            return await self.add_supplier(request)

        elif step == "delete_supplier":
            return await self.delete_supplier(request)

        elif step == "update_order_retrieval_info":
            template, context = await self.handle_update_order_retrieval_info_post(
                request
            )
            return await sync_to_async(render)(request, template, context)
        elif step == "upload_template":
            template, context = await self.handle_upload_template_post(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "peer_upload_template":
            if not await sync_to_async(ShipmentBindingPermission.has_public_permission)(request.user):
                return HttpResponseForbidden("你没有公仓权限创建同行的po!")
            template, context = await self.handle_peer_upload_template_post(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "peer_upload_template_other":
            if not await sync_to_async(ShipmentBindingPermission.has_other_permission)(request.user):
                return HttpResponseForbidden("你没有私仓权限创建同行的po!") 
            template, context = await self.handle_peer_upload_template_other_post(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "download_template":
            return await self.handle_download_template_post()
        elif step == "export_uploaded_packing_list":
            return await sync_to_async(export_order_packing_list)(request)
        elif step == "order_management_search":
            start_date_eta = request.POST.get("start_date_eta")
            end_date_eta = request.POST.get("end_date_eta")
            start_date_etd = request.POST.get("start_date_etd")
            end_date_etd = request.POST.get("end_date_etd")
            template, context = await self.handle_order_management_list_get(
                start_date_eta, end_date_eta, start_date_etd, end_date_etd
            )
            return await sync_to_async(render)(request, template, context)
        elif step == "export_do":
            return await sync_to_async(export_do)(request)
        elif step == "delete_order":
            template, context = await self.handle_delete_order_post(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "cancel_notification":
            template, context = await self.handle_cancel_notification(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "check_destination":
            template, context = await self.handle_check_destination(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "check_order_type_destination":
            template, context = await self.handle_check_order_type_destination(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "export_forecast":
            return await self.handle_export_forecast(request)
        elif step == "export_forecast_other":
            if not await sync_to_async(ShipmentBindingPermission.has_other_permission)(request.user):
                return HttpResponseForbidden("你没有私仓权限创建同行的po!") 
            return await self.handle_export_forecast_other(request)
        elif step == "export_details_by_destination":
            return await self.handle_export_details_by_destination(request)
        elif step == "update_delivery_type_all":
            template, context = await self.handle_update_delivery_type(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "update_container_unpacking_priority":
            template, context = await self.handle_update_container_unpacking_priority(
                request
            )
            return await sync_to_async(render)(request, template, context)
        elif step =="peer_download_template":
            return await self.handle_download_peer_template_post(request)
        elif step == "peer_download_template_other":
            return await self.handle_download_peer_template_other_post(request)
        elif step == "peer_po_save":
            template, context = await self.handle_peer_po_save(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "peer_po_save_other":
            template, context = await self.handle_peer_po_other_save(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "check_order_status":
            template, context = await self.check_order_status(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "delete_repeat_container":
            template, context = await self.delete_repeat_container(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "add_t49_order":
            template, context = await self.add_t49_order(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "modify_is_combina":
            raise ValueError('暂未开放修改计费权限')
    
    async def handle_download_peer_template_other_post(self, request: HttpRequest) -> HttpResponse:
        file_path = (
            Path(__file__)
            .parent.parent.parent.resolve()
            .joinpath("templates/export_file/peer_pallet_template_other.xlsx")
        )
        if not os.path.exists(file_path):
            raise Http404("File does not exist, i DONT KNOW")
        with open(file_path, "rb") as file:
            response = HttpResponse(
                file.read(),
                content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )
            response["Content-Disposition"] = (
                f'attachment; filename="zem_peer_pallet_template_others.xlsx"'
            )
            return response
        
    async def handle_download_peer_template_post(self, request: HttpRequest) -> HttpResponse:
        file_path = (
            Path(__file__)
            .parent.parent.parent.resolve()
            .joinpath("templates/export_file/peer_pallet_template.xlsx")
        )
        if not os.path.exists(file_path):
            raise Http404("File does not exist, i DONT KNOW")
        with open(file_path, "rb") as file:
            response = HttpResponse(
                file.read(),
                content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )
            response["Content-Disposition"] = (
                f'attachment; filename="zem_peer_pallet_template.xlsx"'
            )
            return response

    async def handle_export_forecast(self, request: HttpRequest) -> tuple[Any, Any]:
        selected_orders = json.loads(request.POST.get("selectedOrders", "[]"))
        selected_orders = list(set(selected_orders))
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "vessel_id",
                "container_number",
                "customer_name",
                "retrieval_id",
                "warehouse",
            )
            .values(
                "container_number__container_number",
                "customer_name__zem_name",
                "order_type",
                "vessel_id__vessel_eta",
                "vessel_id__vessel_etd",
                "cancel_time",
                "created_at",
                "retrieval_id__retrieval_carrier",
                "vessel_id__destination_port",
                "vessel_id__master_bill_of_lading",
                "warehouse__name",
                "container_number__container_type",
            )
            .filter(models.Q(container_number__container_number__in=selected_orders))
        )
        for order in orders:
            # 由于carrier的内容为中文，导出的文件中为乱码，所以修改编码，但是这段代码并没有解决编码问题，依旧是乱码，没有找到解决方案
            if order.get("retrieval_id__retrieval_carrier"):
                raw_data = order["retrieval_id__retrieval_carrier"]
                raw_data = raw_data.encode("utf-8")
                encoding = chardet.detect(raw_data)["encoding"]
                order["retrieval_id__retrieval_carrier"] = raw_data.decode(encoding)

        df = pd.DataFrame(orders)
        df = df.rename(
            {
                "container_number__container_number": "container",
                "customer_name__zem_name": "customer",
                "vessel_id__master_bill_of_lading": "MBL",
                "vessel_id__destination_port": "destination_port",
                "vessel_id__vessel_eta": "ETA",
                "vessel_id__vessel_etd": "ETD",
                "retrieval_id__retrieval_carrier": "carrier",
                "container_number__container_type": "container_type",
                "order_type": "order_type",
            },
            axis=1,
        )

        response = HttpResponse(content_type="text/csv")
        response["Content-Disposition"] = f"attachment; filename=forecast.csv"
        df.to_csv(path_or_buf=response, index=False, encoding="utf-8-sig")
        return response

    async def handle_export_forecast_other(self, request: HttpRequest) -> HttpResponse:
        """导出私仓预报（只导出前端选中的订单）"""

        # 1. 获取前端选中的订单 ID
        selected_orders = json.loads(request.POST.get("selectedOrders", "[]"))
        selected_orders = list(set(selected_orders))

        # 2. 只查询选中的订单 + delivery_type=other + 按柜号统计数量
        orders = await sync_to_async(list)(
            PackingList.objects
            .select_related("container_number", "container_number__orders__warehouse")
            .filter(container_number__container_number__in=selected_orders, delivery_type="other")
            .values("container_number__container_number", "container_number__orders__warehouse__name")
            .annotate(packinglist_count=Count("id"))
            .order_by("container_number__container_number")
        )

        # 3. 生成表格
        df = pd.DataFrame(orders)
        df = df.rename(
            {
                "container_number__container_number": "柜号",
                "container_number__orders__warehouse__name": "仓库",
                "packinglist_count": "packinglist私仓数量",
            },
            axis=1,
        )

        # 4. 导出 CSV
        response = HttpResponse(content_type="text/csv")
        response["Content-Disposition"] = 'attachment; filename="forecast.csv"'
        df.to_csv(path_or_buf=response, index=False, encoding="utf-8-sig")

        return response

    async def handle_export_details_by_destination(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        selected_orders = json.loads(request.POST.get("selectedOrders", "[]"))
        selected_orders = list(set(selected_orders))
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "vessel_id",
                "container_number",
                "retrieval_id",
                "warehouse",
                "customer_name",
            )
            .values(
                "container_number__container_number",
                "vessel_id__vessel_etd",
                "retrieval_id__retrieval_destination_area",
                "customer_name__zem_name",
            )
            .filter(models.Q(container_number__container_number__in=selected_orders))
        )
        results = []
        for order in orders:
            container_number = order.get("container_number__container_number")
            vessel_etd = order.get("vessel_id__vessel_etd")
            warehouse = order.get("retrieval_id__retrieval_destination_area")

            # 找报价表
            customer_name = order.get("customer_name__zem_name")
            matching_quotation = await (
                QuotationMaster.objects.filter(
                    effective_date__lte=vessel_etd,
                    is_user_exclusive=True,
                    exclusive_user=customer_name,
                    quote_type='receivable',
                )
                .order_by("-effective_date")
                .afirst()
            )

            if not matching_quotation:
                matching_quotation = await (
                    QuotationMaster.objects.filter(
                        effective_date__lte=vessel_etd,
                        is_user_exclusive=False,  # 非用户专属的通用报价单
                        quote_type='receivable',
                    )
                    .order_by("-effective_date")
                    .afirst()
                )
            if not matching_quotation:
                raise ValueError("找不到报价表")

            # 找组合柜报价
            combina_fee_detail = await FeeDetail.objects.aget(
                quotation_id=matching_quotation.id, fee_type=f"{warehouse}_COMBINA"
            )
            combina_fee = combina_fee_detail.details
            plts_by_destination = await sync_to_async(
                lambda: list(
                    PackingList.objects.filter(
                        container_number__container_number=container_number
                    ).values("destination")
                )
            )()
            matched_regions = self.find_matching_regions(
                plts_by_destination, combina_fee
            )

            combina_keys = "+".join(matched_regions["combina_dests"].keys())
            non_combina_vals = ",".join(matched_regions["non_combina_dests"])
            ups_total_pcs = await sync_to_async(
                lambda: PackingList.objects.filter(
                    container_number__container_number=container_number,
                    destination__icontains="UPS",
                ).aggregate(total=Sum("pcs"))["total"]
            )()
            fxdex_total_pcs = await sync_to_async(
                lambda: PackingList.objects.filter(
                    container_number__container_number=container_number,
                    destination__icontains="FEDEX",
                ).aggregate(total=Sum("pcs"))["total"]
            )()
            results.append(
                {
                    "container_number": container_number,
                    "combina_dests": combina_keys,
                    "non_combina_dests": non_combina_vals,
                    "UPS": ups_total_pcs,
                    "FEDEX": fxdex_total_pcs,
                }
            )

        df = pd.DataFrame(
            results,
            columns=[
                "container_number",
                "combina_dests",
                "non_combina_dests",
                "UPS",
                "FEDEX",
            ],
        )
        df = df.rename(
            {
                "container_number": "柜号",
                "combina_dests": "组合柜的区",
                "non_combina_dests": "非组合柜仓点",
            },
            axis=1,
        )
        response = HttpResponse(content_type="text/csv")
        response["Content-Disposition"] = (
            f"attachment; filename=destination_details.csv"
        )
        df.to_csv(path_or_buf=response, index=False, encoding="utf-8-sig")
        return response
    
    async def handle_peer_po_creation_other(self,request: HttpRequest,context: Dict[str, Any]) -> tuple[Any, Any]:
        customers = await sync_to_async(list)(Customer.objects.all())
        customers = {c.zem_name: c.id for c in customers}
        peer_customer_list = await sync_to_async(
            lambda: list(SystemParameter.objects.filter(category="同行客户", is_active=True).order_by("sort_order", "id").values_list("value", flat=True))
        )()
        peer_customer = {v: v for v in peer_customer_list}
        context.update({
            "customers": customers,
            "order_type": self.order_type,
            "area": self.area,
            "peer_customer": peer_customer,
            "warehouse_options": await sync_to_async(list)(
                ZemWarehouse.objects
                .order_by("name")
                .values_list("name", "name")
            ),
        })

        return self.template_peer_pallet_create_base_other, context
    
    async def handle_peer_po_creation(self,request: HttpRequest,context: Dict[str, Any]) -> tuple[Any, Any]:
        customers = await sync_to_async(list)(Customer.objects.all())
        customers = {c.zem_name: c.id for c in customers}
        peer_customer_list = await sync_to_async(
            lambda: list(SystemParameter.objects.filter(category="同行客户", is_active=True).order_by("sort_order", "id").values_list("value", flat=True))
        )()
        peer_customer = {v: v for v in peer_customer_list}
        context.update({
            "customers": customers,
            "order_type": self.order_type,
            "area": self.area,
            "peer_customer": peer_customer,
            "warehouse_options": await sync_to_async(list)(
                ZemWarehouse.objects
                .order_by("name")
                .values_list("name", "name")
            ),
        })

        return self.template_peer_pallet_create_base, context

    async def handle_order_basic_info_get(self) -> tuple[Any, Any]:
        customers = await sync_to_async(list)(Customer.objects.all())
        original_dict = {c.zem_name: c.id for c in customers}
        customers = {"": ""}
        customers.update(original_dict)
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "vessel_id",
                "container_number",
                "customer_name",
                "container_number__packinglist",
                "retrieval_id",
                "offload_id"
            ).values(
                "container_number__container_number",
                "container_number__weight_lbs",
                "container_number__container_type",
                "customer_name__zem_name",
                "vessel_id",
                "vessel_id__vessel_eta",
                "vessel_id__vessel_etd",
                "vessel_id__vessel",
                "vessel_id__shipping_line",
                "vessel_id__destination_port",
                "vessel_id__master_bill_of_lading",
                "order_type",
                "created_at",
                "retrieval_id__retrieval_destination_area",
                "packing_list_updloaded",
                "cancel_notification",
                "id",
            ).filter(
                (models.Q(created_at__gte=timezone.make_aware(datetime(2024, 8, 19)))
                 | models.Q(container_number__container_number__in=ADDITIONAL_CONTAINER))
                & (models.Q(offload_id__offload_at__isnull=True)|models.Q(offload_id__offload_other_at__isnull=True))
                & models.Q(cancel_notification=False)
            )
        )

        unfinished_orders = [
            o for o in orders
            if
            #基础信息不完整
            not o.get("customer_name__zem_name") or
            not o.get("order_type") or
            not o.get("created_at") or
            not o.get("container_number__container_number") or
            not o.get("vessel_id__master_bill_of_lading") or
            not o.get("vessel_id__vessel_eta") or
            # 航运信息不完整的情况
            not o.get("vessel_id") or
            not o.get("vessel_id__vessel") or
            not o.get("vessel_id__shipping_line") or
            not o.get("vessel_id__destination_port") or
            not o.get("container_number__container_type") or
            not o.get("vessel_id__vessel_etd") or
            # 未上传装箱单的情况
            not o.get("packing_list_updloaded")
        ]
        context = {
            "customers": customers,
            "order_type": self.order_type,
            "area": self.area,
            "container_type": self.container_type,
            "unfinished_orders": unfinished_orders,
        }
        return self.template_order_create_base, context

    async def handle_order_supplemental_info_get(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        _, context = await self.handle_order_basic_info_get()
        container_number = request.GET.get("container_number")
        order = await sync_to_async(
            Order.objects.select_related(
                "customer_name",
                "container_number",
                "retrieval_id",
                "vessel_id",
            ).get
        )(container_number__container_number=container_number)
        packing_list = await sync_to_async(list)(
            PackingList.objects.filter(
                models.Q(container_number__container_number=container_number)
            )
        )
        try:
            vessel = await sync_to_async(Vessel.objects.get)(
                order__container_number__container_number=container_number
            )
        except:
            vessel = []
        container = await sync_to_async(Container.objects.get)(
            container_number=container_number
        )
        if order.customer_name.zem_name and order.order_type and order.created_at and order.container_number.container_number and vessel.master_bill_of_lading and vessel.vessel_etd and vessel.id and vessel.vessel and vessel.shipping_line and vessel.destination_port and order.packing_list_updloaded and order.container_number.container_type and vessel.vessel_eta:
            order.status = "completed"
            await sync_to_async(order.save)()
            return await self.handle_order_basic_info_get()
        context["selected_order"] = order
        context["packing_list"] = packing_list
        context["vessel"] = vessel
        context["shipping_lines"] = SHIPPING_LINE_OPTIONS
        context["delivery_options"] = DELIVERY_METHOD_OPTIONS
        context["delivery_types"] = [
            ("", ""),
            ("公仓", "public"),
            ("其他", "other"),
        ]
        context["container_type"] = self.container_type
        context["packing_list_upload_form"] = UploadFileForm()
        return self.template_order_create_supplement, context

    async def handle_order_management_list_get(
            self,
            start_date_eta: str = None,
            end_date_eta: str = None,
            start_date_etd: str = None,
            end_date_etd: str = None,
    ) -> tuple[Any, Any]:
        # 默认时间：ETA 最近30天
        if not start_date_eta and not start_date_etd:
            start_date_eta = (datetime.now().date() + timedelta(days=-30)).strftime("%Y-%m-%d")
        if not end_date_eta and not end_date_etd:
            end_date_eta = (datetime.now().date() + timedelta(days=30)).strftime("%Y-%m-%d")

        criteria = None

        if start_date_eta and end_date_eta:
            criteria = (
                    (
                            models.Q(
                                vessel_id__vessel_eta__gte=start_date_eta,
                                vessel_id__vessel_eta__lte=end_date_eta,
                            )
                            |
                            models.Q(
                                created_at__gte=start_date_eta,
                                created_at__lte=end_date_eta,
                            )
                    )
                    & ~models.Q(order_type="一件代发")
            )

        if start_date_etd and end_date_etd:
            etd_q = (
                    models.Q(
                        vessel_id__vessel_etd__gte=start_date_etd,
                        vessel_id__vessel_etd__lte=end_date_etd,
                    )
                    & ~models.Q(order_type="一件代发")
            )
            criteria = criteria & etd_q if criteria else etd_q

        # 查询订单
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "vessel_id",
                "container_number",
                "customer_name",
                "retrieval_id",
                "offload_id",
                "warehouse",
            ).prefetch_related("container_number__packinglist_set")
            .filter(criteria if criteria else models.Q())
        )

        # 遍历设置状态
        for order in orders:
            status = "未知"

            # 1. 已取消
            if order.cancel_notification:
                status = "已取消"

            # 2. T49 待追踪
            elif not order.add_to_t49:
                status = "T49待追踪"

            else:
                ret = order.retrieval_id
                offload = order.offload_id
                container = order.container_number

                # 安全判断：防止 None 报错
                if not ret:
                    status = "未设置提柜信息"
                    order.status = status
                    continue

                # 3. 未设置实际提柜时间
                if not ret.actual_retrieval_timestamp:
                    if not ret.retrieval_carrier:
                        status = "待预约提柜"
                    else:
                        status = "待确认提柜"

                # 4. 已提柜，未到仓
                elif not ret.arrive_at_destination:
                    status = "待确认到仓"

                # 5. 已到仓 → 拆柜逻辑
                else:
                    # 取出当前柜子所有托盘的 delivery_type
                    packing_list = await sync_to_async(list)(container.packinglist_set.all())
                    delivery_types = [p.delivery_type for p in packing_list if p.delivery_type]

                    has_public = "public" in delivery_types
                    has_other = "other" in delivery_types
                    all_public = all(d == "public" for d in delivery_types) if delivery_types else False
                    all_other = all(d == "other" for d in delivery_types) if delivery_types else False

                    # 判断地区：LA / SAV
                    if ret.retrieval_destination_area in ["LA", "SAV"]:

                        # 既有公仓也有私仓
                        if has_public and has_other:
                            if not offload.offload_at and not offload.offload_other_at:
                                status = "公仓，私仓待确认拆柜"
                            elif offload.offload_at and not offload.offload_other_at:
                                status = "公仓已拆柜，私仓未拆柜"
                            elif not offload.offload_at and offload.offload_other_at:
                                status = "公仓未拆柜，私仓已拆柜"
                            elif offload.offload_at and offload.offload_other_at:
                                status = "已拆柜"

                        # 全部公仓
                        elif all_public:
                            if not offload.offload_at:
                                status = "公仓待确认拆柜"
                            else:
                                status = "已拆柜"

                        # 全部私仓
                        elif all_other:
                            if not offload.offload_other_at:
                                status = "私仓待确认拆柜"
                            else:
                                status = "已拆柜"

                    # 其他地区
                    else:
                        if not offload.offload_at:
                            status = "待确认拆柜"
                        else:
                            status = "已拆柜"

            order.status = status

        context = {
            "orders": orders,
            "start_date_eta": start_date_eta,
            "end_date_eta": end_date_eta,
            "start_date_etd": start_date_etd,
            "end_date_etd": end_date_etd,
        }

        return self.template_order_list, context

    async def handle_order_management_container_get(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        container_number = request.GET.get("container_number")
        customers = await sync_to_async(list)(Customer.objects.all())
        customers = {c.zem_name: c.id for c in customers}
        order = await sync_to_async(
            Order.objects.select_related(
                "customer_name",
                "container_number",
                "retrieval_id",
                "vessel_id",
                "warehouse",
                "offload_id",
                "shipment_id",
            ).get
        )(container_number__container_number=container_number)
        packing_list = await sync_to_async(list)(
            PackingList.objects.filter(
                models.Q(container_number__container_number=container_number)
            )
        )
        offload = order.offload_id
        context = {
            "selected_order": order,
            "packing_list": packing_list,
            "vessel": order.vessel_id,
            "retrieval": order.retrieval_id,
            "shipping_lines": SHIPPING_LINE_OPTIONS,
            "delivery_options": DELIVERY_METHOD_OPTIONS,
            "packing_list_upload_form": UploadFileForm(),
            "can_import_packing_list": can_import_packing_list(offload),
            "order_type": self.order_type,
            "container_type": self.container_type,
            "customers": customers,
            "area": self.area,
            "offload_at": offload.offload_at if offload else None,
            "offload_other_at": offload.offload_other_at if offload else None,
            "cancel_access": await sync_to_async(
                request.user.groups.filter(name="create_order").exists
            )(),
        }
        context["carrier_options"] = await sync_to_async(list)(
            ContainerPickupCarrier.objects
            .filter(is_active=True)
            .order_by("name")
            .values_list("name", "name")
        )
        context["warehouse_options"] = await sync_to_async(list)(
            ZemWarehouse.objects
            .order_by("name")
            .values_list("name", "name")
        )
        context["delivery_types"] = [
            ("", ""),
            ("公仓", "public"),
            ("其他", "other"),
        ]
        non_combina_region = getattr(request, "non_combina_region", 0)
        combina_region = getattr(request, "combina_region", 0)
        
        abnormal_container = getattr(request, "abnormal_container", 0)
        if combina_region or non_combina_region:
            container = await sync_to_async(Container.objects.get)(container_number=container_number)
            is_combina = getattr(request, "is_combina", 0)
            context["is_combina"] = is_combina
            context["non_combina_reason"] = container.non_combina_reason
            context["check_destination"] = True
            context["non_combina_region"] = non_combina_region 
            context["combina_region"] = combina_region
            destination_counts = {}
            for destinations in combina_region.values():
                for destination in destinations:
                    name = str(destination).strip().upper()
                    if name:
                        destination_counts[name] = destination_counts.get(name, 0) + 1
            context["duplicate_combina_destinations"] = [
                {"destination": name, "count": count}
                for name, count in sorted(destination_counts.items()) if count > 1
            ]
            context["quotation_file"] = getattr(request, "quotation_file")
        else:
            context["check_destination"] = False
            context["non_combina_region"] = non_combina_region
            context["combina_region"] = combina_region
        context["abnormal_container"] = abnormal_container
        return self.template_order_details, context

    async def handle_create_order_basic_post(
            self, request: HttpRequest
    ) -> tuple[Any, Any]:
        customer_id = request.POST.get("customer")
        customer = await sync_to_async(Customer.objects.get)(id=customer_id)
        order_type = request.POST.get("order_type")
        area = request.POST.get("area")
        destination = request.POST.get("destination")
        container_number = request.POST.get("container_number")
        mbl = request.POST.get("mbl")
        etd_str = request.POST.get("etd")  # 原始字符串
        eta_str = request.POST.get("eta")  # 原始字符串
        is_expiry_guaranteed = (
            True if request.POST.get("is_expiry_guaranteed", None) else False
        )
        created_at_str = request.POST.get("created_at")

        # 处理日期格式：将纯日期转换为带时间的datetime，空值设为None
        def parse_date(date_str):
            if not date_str:  # 为空时返回None
                return None
            try:
                # 前端传的是日期（YYYY-MM-DD），转换为datetime（YYYY-MM-DD 00:00:00）
                return datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.get_current_timezone())
            except ValueError:
                raise RuntimeError(f"无效的日期格式: {date_str}，请使用YYYY-MM-DD")

        # 解析日期（etd可为空，eta和created_at必传）
        etd = parse_date(etd_str)
        eta = parse_date(eta_str)
        created_at = parse_date(created_at_str)

        # 处理已存在的柜号
        try:
            existing_order = await sync_to_async(Order.objects.get)(
                container_number__container_number=container_number
            )
            if existing_order:
                old_created_at = await sync_to_async(lambda: existing_order.created_at)()
                year_month = old_created_at.strftime("%Y%m")
                old_container = await sync_to_async(lambda: existing_order.container_number)()
                old_container.container_number = f"{old_container.container_number}_{year_month}"
                await sync_to_async(old_container.save)()
        except ObjectDoesNotExist:
            pass

        if await sync_to_async(list)(
                Order.objects.filter(container_number__container_number=container_number)
        ):
            raise RuntimeError(f"Container {container_number} exists!")

        # 生成UUID
        order_id = str(
            uuid.uuid3(
                uuid.NAMESPACE_DNS,
                str(uuid.uuid4()) + customer.zem_name + created_at_str,
            )
        )
        retrieval_id = str(uuid.uuid3(uuid.NAMESPACE_DNS, order_id + container_number))
        offload_id = str(uuid.uuid3(uuid.NAMESPACE_DNS, order_id + order_type))
        vessel_id = str(
            uuid.uuid3(uuid.NAMESPACE_DNS, container_number + (mbl or ""))
        )

        # 保存集装箱
        container_data = {
            "container_number": request.POST.get("container_number").upper().strip(),
            "is_expiry_guaranteed": is_expiry_guaranteed,
            "note": request.POST.get("note"),
        }
        container = Container(**container_data)
        await sync_to_async(container.save)()

        # 保存船舶信息（允许etd为空）
        vessel_data = {
            "vessel_id": vessel_id,
            "master_bill_of_lading": mbl,
            "vessel_etd": etd,  # 可为None
            "vessel_eta": eta,  # 必传，已通过前端验证
        }
        vessel = Vessel(**vessel_data)
        await sync_to_async(vessel.save)()

        # 保存其他关联表
        retrieval_data = {
            "retrieval_id": retrieval_id,
            "retrieval_destination_area": (
                area if order_type in ("转运", "转运组合") else destination
            ),
        }
        retrieval = Retrieval(**retrieval_data)
        await sync_to_async(retrieval.save)()

        offload_data = {
            "offload_id": offload_id,
            "offload_required": True if order_type in ("转运", "转运组合") else False,
        }
        offload = Offload(**offload_data)
        await sync_to_async(offload.save)()

        # 保存订单
        order_data = {
            "order_id": order_id,
            "customer_name": customer,
            "created_at": created_at,
            "order_type": order_type,
            "container_number": container,
            "retrieval_id": retrieval,
            "offload_id": offload,
            "vessel_id": vessel,
            "packing_list_updloaded": False,
        }
        order = Order(**order_data)
        await sync_to_async(order.save)()

        return await self.handle_order_basic_info_get()

    async def handle_create_order_basic_post_v1(
            self, request: HttpRequest
    ) -> tuple[Any, Any]:
        # ---------- 公共字段（全部订单共用） ----------
        customer_text = request.POST.get("customer", "").strip()
        order_type = request.POST.get("order_type", "")
        # 【公共：全局所属仓、直送地址，所有批量订单共用】
        area_global = request.POST.get("area", "").strip()
        destination_global = request.POST.get("destination", "").strip()

        etd_str = request.POST.get("etd")
        eta_str = request.POST.get("eta")
        created_at_str = request.POST.get("created_at")

        # ========== 解析 items[N][key] 明细行（仅：container_number, mbl, is_expiry_guaranteed, note） ==========
        def parse_items_post(post_data):
            item_pattern = re.compile(r"^items\[(\d+)\]\[(\w+)\]$")
            rows = {}
            for key, value in post_data.items():
                match = item_pattern.match(key)
                if not match:
                    continue
                idx = int(match.group(1))
                field = match.group(2)
                if idx not in rows:
                    rows[idx] = {}
                if field == "is_expiry_guaranteed":
                    rows[idx][field] = (value == "true")
                else:
                    rows[idx][field] = value.strip() if value else ""
            sorted_rows = [rows[i] for i in sorted(rows.keys())]
            return sorted_rows

        item_rows = parse_items_post(request.POST)
        count = len(item_rows)
        if count <= 0:
            raise RuntimeError("请先生成明细表单！")

        # 日期解析函数
        def parse_date(date_str):
            if not date_str:
                return None
            try:
                return datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.get_current_timezone())
            except ValueError:
                raise RuntimeError(f"无效的日期格式: {date_str}，请使用YYYY‑MM‑DD")

        etd = parse_date(etd_str)
        eta = parse_date(eta_str)
        created_at = parse_date(created_at_str)

        @sync_to_async
        def batch_create():
            with transaction.atomic():
                try:
                    customer_obj = Customer.objects.get(zem_name=customer_text)
                except Customer.DoesNotExist:
                    raise RuntimeError(f"客户【{customer_text}】不存在，请先维护客户档案")

                for idx, row in enumerate(item_rows):
                    # 明细行只取行内字段；area / destination 使用全局公共值
                    container_number_raw = row.get("container_number", "").upper().strip()
                    mbl = row.get("mbl", "").strip()
                    is_expiry_guaranteed = row.get("is_expiry_guaranteed", False)
                    note = row.get("note", "")

                    if not container_number_raw:
                        raise RuntimeError(f"第{idx + 1}条，柜号不能为空")

                    # 柜号重复处理
                    try:
                        existing_order = Order.objects.get(
                            container_number__container_number=container_number_raw
                        )
                        if existing_order:
                            old_created_at = existing_order.created_at
                            year_month = old_created_at.strftime("%Y%m")
                            old_container = existing_order.container_number
                            old_container.container_number = f"{old_container.container_number}_{year_month}"
                            old_container.save()
                    except ObjectDoesNotExist:
                        pass

                    exists = list(Order.objects.filter(container_number__container_number=container_number_raw))
                    if exists:
                        raise RuntimeError(f"第{idx + 1}条，Container {container_number_raw} exists!")

                    order_id = str(
                        uuid.uuid3(
                            uuid.NAMESPACE_DNS,
                            str(uuid.uuid4()) + customer_text + created_at_str,
                        )
                    )
                    retrieval_id = str(uuid.uuid3(uuid.NAMESPACE_DNS, order_id + container_number_raw))
                    offload_id = str(uuid.uuid3(uuid.NAMESPACE_DNS, order_id + order_type))
                    vessel_id = str(
                        uuid.uuid3(uuid.NAMESPACE_DNS, container_number_raw + (mbl or ""))
                    )

                    container = Container.objects.create(
                        container_number=container_number_raw,
                        is_expiry_guaranteed=is_expiry_guaranteed,
                        note=note,
                    )
                    vessel = Vessel.objects.create(
                        vessel_id=vessel_id,
                        master_bill_of_lading=mbl,
                        vessel_etd=etd,
                        vessel_eta=eta,
                    )

                    # ✅ 使用全局公共 area_global / destination_global
                    retrieval_data = {
                        "retrieval_id": retrieval_id,
                        "retrieval_destination_area": (
                            area_global if order_type in ("转运", "转运组合") else destination_global
                        ),
                    }
                    retrieval = Retrieval.objects.create(**retrieval_data)

                    offload = Offload.objects.create(
                        offload_id=offload_id,
                        offload_required=True if order_type in ("转运", "转运组合") else False,
                    )

                    order_data = {
                        "order_id": order_id,
                        "customer_name": customer_obj,
                        "created_at": created_at,
                        "order_type": order_type,
                        "container_number": container,
                        "retrieval_id": retrieval,
                        "offload_id": offload,
                        "vessel_id": vessel,
                        "packing_list_updloaded": False,
                    }
                    order = Order(**order_data)
                    order.save()

        await batch_create()
        return await self.handle_order_basic_info_get()

    async def handle_update_order_basic_info_post(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        # check if container number is changed
        input_container_number = request.POST.get("container_number")
        original_container_number = request.POST.get("original_container_number")
        order = await sync_to_async(
            Order.objects.select_related(
                "customer_name",
                "container_number",
                "retrieval_id",
                "vessel_id",
                "offload_id",
            ).get
        )(container_number__container_number=original_container_number)
        container = order.container_number
        retrieval = order.retrieval_id
        offload = order.offload_id
        vessel = order.vessel_id
        if input_container_number != original_container_number:
            # check if the input container exists
            new_container = await sync_to_async(list)(
                Container.objects.filter(container_number=input_container_number)
            )
            if new_container:
                raise ValueError(f"container {input_container_number} exists!")
            else:
                container.container_number = input_container_number
        container.container_type = request.POST.get("container_type")
        vessel.master_bill_of_lading = request.POST.getlist('mbl')[0]
        weight = request.POST.get("weight")
        if weight:
            weight=float(weight)
            weight *= 2.20462
            container.weight_lbs = weight
        weight_lbs = request.POST.get("weight_lbs", "").strip()
        if weight_lbs in ("", "None"):
            container.weight_lbs = None
        else:
            try:
                container.weight_lbs = float(weight_lbs)
            except ValueError:
                container.weight_lbs = None
        container.is_special_container = (
            True if request.POST.get("is_special_container", None) else False
        )
        is_expiry_guaranteed = (
            True if request.POST.get("is_expiry_guaranteed", None) else False
        )
        container.is_expiry_guaranteed = is_expiry_guaranteed
        if not request.POST.get("is_special_container", None):
            container.note = ""
        else:
            container.note = request.POST.get("note")

        # check cunstomer
        input_customer_id = request.POST.get("customer")
        original_customer_id = request.POST.get("original_customer")
        if input_customer_id != original_customer_id:
            order.customer_name = await sync_to_async(Customer.objects.get)(
                id=input_customer_id
            )

        # check order_type
        input_order_type = request.POST.get("order_type")
        original_order_type = request.POST.get("original_order_type")
        if input_order_type == original_order_type:
            # order type not changed
            if original_order_type == "直送":
                # update destination
                retrieval.retrieval_destination_area = (
                    request.POST.get("destination").upper().strip()
                )
            else:
                # update retrieval area
                retrieval.retrieval_destination_area = request.POST.get("area")
        else:
            order.order_type = input_order_type
            if original_order_type == "直送":
                # DD to TD
                offload.offload_required = True
                retrieval.retrieval_destination_area = request.POST.get("area")
                order.packing_list_updloaded = True
            else:
                if input_order_type == "直送":
                    # TD/转运组合 to DD
                    offload.offload_required = False
                    retrieval.retrieval_destination_area = (
                        request.POST.get("destination").upper().strip()
                    )

        await sync_to_async(offload.save)()
        await sync_to_async(retrieval.save)()
        await sync_to_async(container.save)()
        await sync_to_async(vessel.save)()
        await sync_to_async(order.save)()
        if is_expiry_guaranteed:
            #如果是保时效的，就重新判断一下优先级
            await self._update_container_unpacking_priority(input_container_number)
        mutable_get = request.GET.copy()
        mutable_get["container_number"] = container.container_number
        mutable_get["step"] = "container_info_supplement"
        request.GET = mutable_get
        source = request.POST.get("source")
        if source == "order_management":
            return await self.handle_order_management_container_get(request)
        else:
            return await self.handle_order_supplemental_info_get(request)

    @sync_to_async
    def update_container_by_number(self, container_number, container_type):
        # 所有同步代码在这里执行，与异步上下文完全隔离
        Container.objects.filter(container_number=container_number).update(
            container_type=container_type
        )

    async def handle_update_order_shipping_info_post(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        container_number = request.POST.get("container_number")
        container_type = request.POST.get("container_type")
        if request.POST.get("is_vessel_created").upper().strip() == "YES":
            vessel = await sync_to_async(Vessel.objects.get)(
                models.Q(order__container_number__container_number=container_number)
            )
            vessel.destination_port = request.POST.get("pod").upper().strip()
            vessel.shipping_line = request.POST.get("shipping_line").strip()
            vessel.vessel = request.POST.get("vessel").upper().strip()
            vessel.vessel_eta = request.POST.get("eta")
            vessel.vessel_etd = request.POST.get("etd")
            await sync_to_async(vessel.save)()
            await self.update_container_by_number(container_number, container_type)
        else:
            await self.update_container_by_number(container_number, container_type)
            order = await sync_to_async(Order.objects.get)(
                models.Q(container_number__container_number=container_number)
            )
            vessel_id = str(
                uuid.uuid3(
                    uuid.NAMESPACE_DNS, container_number + request.POST.get("mbl")
                )
            )
            vessel = Vessel(
                vessel_id=vessel_id,
                destination_port=request.POST.get("pod").upper().strip(),
                shipping_line=request.POST.get("shipping_line"),
                vessel=request.POST.get("vessel").upper().strip(),
                vessel_eta=request.POST.get("eta"),
                vessel_etd=request.POST.get("etd"),
            )
            await sync_to_async(vessel.save)()
            order.vessel_id = vessel
            await sync_to_async(order.save)()
        mutable_get = request.GET.copy()
        mutable_get["container_number"] = container_number
        mutable_get["step"] = "container_info_supplement"
        request.GET = mutable_get
        source = request.POST.get("source")
        if source == "order_management":
            return await self.handle_order_management_container_get(request)
        else:
            return await self.handle_order_supplemental_info_get(request)

    async def handle_update_order_retrieval_info_post(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        # 与港前 OCT 页保持相同的时间格式和时区；旧表单未传字段时保留原值。
        if "planned_release_time" in request.POST:
            release_time = request.POST.get("planned_release_time", "").strip()
            try:
                planned_release_time = (
                    timezone.make_aware(datetime.strptime(release_time, "%Y-%m-%dT%H:%M"))
                    if release_time else None
                )
            except ValueError:
                return "error_template.html", {"error": "放行时间格式无效，应为 YYYY-MM-DDTHH:MM"}
        container_number = request.POST.get("container_number")
        order = await sync_to_async(Order.objects.select_related("retrieval_id").get)(
            container_number__container_number=container_number
        )
        destination = request.POST.get("retrieval_destination_precise")
        order_type = order.order_type
        if order_type == "转运" or order_type == "转运组合":
            warehouse = await sync_to_async(ZemWarehouse.objects.get)(name=destination)
            order.warehouse = warehouse
            await sync_to_async(order.save)()
        retrieval = await sync_to_async(Retrieval.objects.get)(
            models.Q(retrieval_id=order.retrieval_id)
        )
        tzinfo = self._parse_tzinfo(retrieval.retrieval_destination_precise)
        retrieval.retrieval_carrier = request.POST.get("retrieval_carrier")
        retrieval.retrieval_destination_precise = request.POST.get(
            "retrieval_destination_precise"
        )
        target_retrieval_timestamp = request.POST.get("target_retrieval_timestamp")
        retrieval.target_retrieval_timestamp = (
            self._parse_ts(target_retrieval_timestamp, tzinfo)
            if target_retrieval_timestamp
            else None
        )
        actual_retrieval_timestamp = request.POST.get("actual_retrieval_timestamp")
        retrieval.actual_retrieval_timestamp = (
            self._parse_ts(actual_retrieval_timestamp, tzinfo)
            if actual_retrieval_timestamp
            else None
        )

        arrive_at = request.POST.get("arrive_at")
        retrieval.arrive_at = self._parse_ts(arrive_at, tzinfo) if arrive_at else None
        empty_returned_at = request.POST.get("empty_returned_at")
        retrieval.empty_returned_at = (
            self._parse_ts(empty_returned_at, tzinfo) if empty_returned_at else None
        )
        if not empty_returned_at:
            retrieval.empty_returned = False
        if "planned_release_time" in request.POST:
            retrieval.planned_release_time = planned_release_time
        retrieval.note = request.POST.get("retrieval_note").strip()
        await sync_to_async(retrieval.save)()
        mutable_get = request.GET.copy()
        mutable_get["container_number"] = container_number
        mutable_get["step"] = "container_info_supplement"
        request.GET = mutable_get
        return await self.handle_order_management_container_get(request)

    #更新5月1之后所有柜子的优先级
    async def handle_update_container_unpacking_priority(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        container_numbers = await sync_to_async(
            lambda: list(
                Order.objects.filter(
                    created_at__date__gt=date(2025, 7, 1)
                ).values_list("container_number__container_number", flat=True).distinct()
            )
        )()

        for container_number in container_numbers:
            await self._update_container_unpacking_priority(container_number)

        return await self.handle_order_management_container_get(request)
    
    #给定一个柜号，判定这个柜子的优先级
    async def _update_container_unpacking_priority(
        self, container_number:str
    ) -> None:
        # 把所有有快递的，都直接优先级定位P1
        has_ups_fedex = await sync_to_async(
            lambda: (
                PackingList.objects.filter(
                    container_number__container_number=container_number,
                    delivery_method__in=["UPS", "FEDEX"]
                ).exists()
                or
                Pallet.objects.filter(
                    container_number__container_number=container_number,
                    delivery_method__in=["UPS", "FEDEX"]
                ).exists()
            )
        )()
        is_expiry_guaranteed = await sync_to_async(
            lambda: Container.objects.filter(
                container_number=container_number,
                is_expiry_guaranteed=True
            ).exists()
        )()
        if has_ups_fedex and is_expiry_guaranteed:
            priority = "P1"
        elif has_ups_fedex or is_expiry_guaranteed:
            priority = "P2"      
        else:
            has_shipment = await sync_to_async(
                lambda: (
                    PackingList.objects.filter(
                        container_number__container_number=container_number,
                        shipment_batch_number__isnull=False
                    ).exists()
                    or
                    Pallet.objects.filter(
                        container_number__container_number=container_number,
                        shipment_batch_number__isnull=False
                    ).exists()
                )
            )()
            priority = "P3" if has_shipment else "P4"
        await sync_to_async(
            lambda: Order.objects.filter(
                container_number__container_number=container_number
            ).update(unpacking_priority=priority)
        )()

    async def check_order_status(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        order_id = request.POST.get("order_id")
        await Order.objects.filter(id=order_id).aupdate(status="checked")
        return await self.handle_order_management_container_get(request)


    async def repeat_t49_all(self) -> tuple[Any, Any]:
        """
        T49待追踪订单（add_to_t49=False且满足过滤条件）
        """
        # 公共过滤条件（抽离复用，避免重复代码）
        common_filter = (
                (models.Q(created_at__gte=timezone.make_aware(datetime(2024, 8, 19)))
                 | models.Q(container_number__container_number__in=ADDITIONAL_CONTAINER))
                & (models.Q(offload_id__offload_at__isnull=True)|models.Q(offload_id__offload_other_at__isnull=True))
                & models.Q(cancel_notification=False)
        )
        t49_pending_orders = await sync_to_async(list)(
            Order.objects.select_related("container_number")
            .values(
                "id",
                "created_at",
                "container_number__container_number",
                "add_to_t49"
            )
            .filter(
                common_filter,
                add_to_t49=False
            )
            .order_by("-created_at")
        )

        context = {
            "t49_pending_orders": t49_pending_orders,
            "t49_pending_count": len(t49_pending_orders),
        }

        return self.template_repeat_t49_all, context

    async def repeat_all(self) -> tuple[Any, Any]:
        """
        分两组查询：
        柜号订单 未拆柜订单
        """
        common_filter = (
                models.Q(created_at__gte=timezone.make_aware(datetime(2024, 8, 19)))
                & (models.Q(offload_id__offload_at__isnull=True)|models.Q(offload_id__offload_other_at__isnull=True))
                & models.Q(offload_id__offload_other_at__isnull=True)
                & models.Q(cancel_notification=False)
        )

        duplicate_orders = await sync_to_async(list)(
            Order.objects.select_related("container_number")
            .values(
                "id",
                "created_at",
                "container_number__container_number",
                "container_number__id",
            )
            .filter(
                common_filter,
            )
            .order_by("container_number__container_number", "-created_at")
        )

        context = {
            "duplicate_orders": duplicate_orders,
        }

        return self.template_repeat_all, context

    async def create_warehouse_get(self) -> tuple[Any, Any]:
        """
        select-新增仓库及供应商
        """
        zem_warehouse = await sync_to_async(list)(
            ZemWarehouse.objects.values("id", "name", "address")
        )

        supplier = await sync_to_async(list)(
            ContainerPickupCarrier.objects.filter(is_active=True).values("id", "name")
        )

        context = {
            "zem_warehouse": zem_warehouse,
            "supplier": supplier,
        }

        return self.template_create_warehouse_get, context

    async def add_warehouse(self, request):
        name = request.POST.get("name", "").strip()
        address = request.POST.get("address", "").strip()
        exists = await sync_to_async(
            ZemWarehouse.objects.filter(name=name).exists
        )()

        if exists:
            return JsonResponse({"success": False, "message": "仓库已存在"})

        await sync_to_async(ZemWarehouse.objects.create)(
            name=name,
            address=address
        )

        return JsonResponse({"success": True, "message": "新增仓库成功"})

    async def delete_warehouse(self, request):
        warehouse_id = request.POST.get("id")

        if not warehouse_id:
            return JsonResponse({"success": False, "message": "缺少仓库ID"})

        warehouse = await sync_to_async(
            ZemWarehouse.objects.filter(id=warehouse_id).first
        )()

        if not warehouse:
            return JsonResponse({"success": False, "message": "仓库不存在"})

        await sync_to_async(warehouse.delete)()

        return JsonResponse({"success": True, "message": "删除仓库成功"})

    async def add_supplier(self, request):
        name = request.POST.get("name", "").strip()
        supplier = await sync_to_async(
            ContainerPickupCarrier.objects.filter(name=name).first
        )()

        if supplier:
            if supplier.is_active:
                return JsonResponse({"success": False, "message": "供应商已存在"})

            supplier.is_active = True
            await sync_to_async(supplier.save)()
            return JsonResponse({"success": True, "message": "供应商已重新启用"})

        await sync_to_async(ContainerPickupCarrier.objects.create)(
            name=name,
            is_active=True
        )

        return JsonResponse({"success": True, "message": "新增供应商成功"})

    async def delete_supplier(self, request):
        supplier_id = request.POST.get("id")

        if not supplier_id:
            return JsonResponse({"success": False, "message": "缺少供应商ID"})

        supplier = await sync_to_async(
            ContainerPickupCarrier.objects.filter(id=supplier_id).first
        )()

        if not supplier:
            return JsonResponse({"success": False, "message": "供应商不存在"})

        supplier.is_active = False
        await sync_to_async(supplier.save)()

        return JsonResponse({"success": True, "message": "删除供应商成功"})



    async def delete_repeat_container(
            self, request: HttpRequest
    ) -> tuple[Any, Any]:
        order_id = request.POST.get("order_id")
        container_number_id = request.POST.get("container_number_id")
        await sync_to_async(
            Order.objects.filter(id=order_id).delete,
            thread_sensitive=False  # 非线程敏感，提升异步执行效率
        )()

        await sync_to_async(
            Container.objects.filter(id=container_number_id).delete,
            thread_sensitive=False
        )()

        return await self.repeat_all()

    async def add_t49_order(
            self, request: HttpRequest
    ) -> tuple[Any, Any]:
        order_id = request.POST.get("order_id")
        await sync_to_async(
            Order.objects.filter(id=order_id).update,
            thread_sensitive=False  # 非线程敏感操作，提升执行效率
        )(add_to_t49=True)
        return await self.repeat_t49_all()

    async def handle_peer_po_other_save(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        '''同行货物录入'''
        container_number = request.POST.get("container_number")
        container_type = request.POST.get("container_type", '40HQ/GP')
        customer_name = request.POST.get("customer_name")
        warehouse = request.POST.get("warehouse")
        order_type = request.POST.get("order_type", '转运')
        retrieval_destination_precise = request.POST.get("retrieval_destination_precise", warehouse)
        # 现在用户直接选择完整的仓库代码，所以不需要转换
        warehouse_code = warehouse
        warehouse_des = warehouse.split("-")[0]
        
        #更新基本信息
        customer = await sync_to_async(Customer.objects.get)(
            models.Q(zem_name=customer_name) | models.Q(accounting_name=customer_name)
        )
        created_at = datetime.now()
        #检查柜号是否重复，如果重复就重新起柜号名，这里重新起步报错是因为，这本来就是系统给随机起的
        is_modify_con = False
        try:
            existing_order = await sync_to_async(Order.objects.get)(
                container_number__container_number=container_number
            )
            if existing_order:
                container_number = await self._naming_container(customer_name)
                is_modify_con = True
        except ObjectDoesNotExist:
            pass

        weights = sum(float(weight) for weight in request.POST.getlist("total_weight"))
        pallets = sum(int(plt) for plt in request.POST.getlist("total_pallet"))
        order_id = str(
            uuid.uuid3(
                uuid.NAMESPACE_DNS,
                str(uuid.uuid4())
                + customer.zem_name
                + created_at.strftime("%Y-%m-%d %H:%M:%S"),
            )
        )
        retrieval_id = str(uuid.uuid3(uuid.NAMESPACE_DNS, order_id + container_number))
        offload_id = str(uuid.uuid3(uuid.NAMESPACE_DNS, order_id + order_type))

        container_data = {
            "container_number": container_number,
            "container_type": container_type,
            "weight_lbs": weights,
            "is_special_container": 'False',
            "is_expiry_guaranteed": 'False',
            "note": '',
        }
        container = Container(**container_data)
        await sync_to_async(container.save)()

        retrieval_data = {
            "retrieval_id": retrieval_id,
            "retrieval_destination_area": warehouse_des,
            'retrieval_destination_precise': retrieval_destination_precise,
            'retrieval_carrier': '自取',
            'target_retrieval_timestamp': created_at,
            'target_retrieval_timestamp_lower': created_at,
            'scheduled_at': created_at,
            'actual_retrieval_timestamp': created_at,
            'arrive_at': created_at,
            'arrive_at_destination': 'True',
            'empty_returned': 'True',
            'empty_returned_at': created_at,
            "planned_release_time":created_at,
            "temp_t49_available_for_pickup": True,
        }
        retrieval = Retrieval(**retrieval_data)
        await sync_to_async(retrieval.save)()

        def generate_mbl(letter_length=4, digit_length=13):
            """前4位随机大写字母（不重复），后13位随机数字"""
            random_letters = ''.join(random.sample(string.ascii_uppercase, letter_length))
            random_digits = ''.join(random.choices(string.digits, k=digit_length))
            return random_letters + random_digits

        mbl = generate_mbl()
        vessel_id = str(
            uuid.uuid3(uuid.NAMESPACE_DNS, container_number + (mbl or ""))
        )
        etd = date.today()
        eta = date.today()
        vessel_data = {
            "vessel_id": vessel_id,
            "master_bill_of_lading": mbl,
            "vessel_etd": etd,  # 可为None
            "vessel_eta": eta,  # 必传，已通过前端验证
        }
        vessel = Vessel(**vessel_data)
        await sync_to_async(vessel.save)()

        offload_data = {
            "offload_id": offload_id,
            "offload_at": created_at,
            "offload_other_at": created_at,
            "offload_required": True ,
            'total_pallet': pallets,
        }
        offload = Offload(**offload_data)
        await sync_to_async(offload.save)()

        warehouse = await sync_to_async(ZemWarehouse.objects.get)(name=warehouse_code)
        order_data = {
            "order_id": order_id,
            "customer_name": customer,
            "created_at": created_at,
            "order_type": order_type,
            "container_number": container,
            "retrieval_id": retrieval,
            "vessel_id": vessel,
            "offload_id": offload,
            'warehouse': warehouse,
            'add_to_t49': 'True',
            "packing_list_updloaded": True,
            "unpacking_priority": 'P4',  #因为这是同行的货，都是卡派，默认就是P4，等到录完数据有约时，会自动判断改成P3
        }
        order = Order(**order_data)   
        await sync_to_async(order.save)()
        
        #然后要构建Packinglist和Pallet表
        order = await sync_to_async(
            Order.objects.select_related(
                "container_number", "offload_id", "vessel_id"
            ).get
        )(container_number__container_number=container_number)
        await self._create_other_packinglist(request,container_number,warehouse_code,order)
        context = {
            'is_modify_con':False,
            'is_save_con': True,
            'container_number': container_number,
        }
        return await self.handle_peer_po_creation_other(request,context)

    async def _create_other_packinglist(self, request:HttpRequest, container_number:str,warehouse_code:str,order:Order) -> None:
        destination_list = request.POST.getlist("destination")
        for idx, destination in enumerate(destination_list):
            if "WALMART" in destination.upper():
                parts = destination.split("-")
                destination_list[idx] = "Walmart-" + parts[1]
            else:
                destination_list[idx] = destination.upper().strip()
        # Generate PO_ID
        po_ids = []
        po_id_hash = {}
        seq_num = 1
        for dm, dt, sm, dest in zip_longest(
                request.POST.getlist("delivery_method"),
                request.POST.getlist("delivery_type"),
                request.POST.getlist("shipping_mark"),
                destination_list,
                fillvalue='',
        ):
            po_id: str = ""
            po_id_seg: str = ""
            po_id_hkey: str = ""
            if dm in ["暂扣留仓(HOLD)", "暂扣留仓"]:
                po_id_hkey = f"{container_number}-{dm}-{dest}-{sm}"
                po_id_seg = (
                    f"H{sm[-4:] if sm else ''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                )
            elif dm == "客户自提" or dest == "客户自提":
                po_id_hkey = f"{container_number}-{dm}-{dest}-{sm}"
                po_id_seg = (
                    f"S{sm[-4:]}"
                    if sm
                    else f"S{''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                )
            else:
                po_id_hkey = f"{container_number}-{dm}-{dest}-{sm}"
                po_id_seg = f"{DELIVERY_METHOD_CODE.get(dm, 'UN')}{dest.replace(' ', '').split('-')[-1]}"
            if po_id_hkey in po_id_hash:
                po_id = po_id_hash.get(po_id_hkey)
            else:
                container_tag = f"{container_number[:2].upper()}{container_number[-4:]}"

                random.seed(container_number[-4:])
                po_id = (
                    f"{container_tag}"
                    f"{''.join(random.choices(string.ascii_uppercase + string.digits, k=6))}"
                    f"{po_id_seg}"
                    f"{seq_num}"
                )
                po_id = re.sub(r"[\u4e00-\u9fff]", "", po_id)
                po_id_hash[po_id_hkey] = po_id
                seq_num += 1
            po_ids.append(po_id)
        del po_id_hash, po_id, po_id_seg, po_id_hkey
        
        fields = [
            request.POST.getlist("delivery_method"),
            request.POST.getlist("mark") or [''],
            request.POST.getlist("details") or [''],
            destination_list,
            request.POST.getlist("total_pcs"),
            request.POST.getlist("total_weight"),
            request.POST.getlist("total_weight_kg"),
            request.POST.getlist("total_cbm"),
            request.POST.getlist("total_pallet"),
            po_ids,
            ["other"] * max(len(request.POST.getlist("delivery_method") or []), 1)
        ]
        #填充空列和最长的长度相同
        max_length = max(len(field) for field in fields)
        padded_fields = []
        for field in fields:
            if len(field) < max_length:
                padded_fields.append(field + [''] * (max_length - len(field)))
            else:
                padded_fields.append(field)
        pl_data = zip(*padded_fields, strict=True)
        pl_data = list(zip(*padded_fields, strict=True))
        pl_to_create = [
            PackingList(
                container_number=order.container_number,
                delivery_method=d[0],
                shipping_mark=d[1].strip(),
                fba_id='',
                ref_id='',
                destination=d[3],
                pcs=int(float(d[4])),              
                total_weight_lbs=d[5],
                total_weight_kg=d[6],
                cbm=d[7],
                PO_ID=d[9],
                delivery_type="other",
            )
            for d in pl_data
        ]
        await sync_to_async(bulk_create_with_history)(pl_to_create, PackingList)

        #建完packinglist之后，再建pallet记录
        pallet_data = []
        for p in pl_data:
            pallet_data += await self._peer_split_pallet(order,int(p[4]),int(p[8]),float(p[7]),float(p[6]),p[3],p[0],p[10],p[1],'','',p[9],warehouse_code)

        pallet_instances = [Pallet(**d) for d in pallet_data]
        await sync_to_async(bulk_create_with_history)(pallet_instances, Pallet)

    async def handle_peer_po_save(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        '''同行货物录入'''
        container_number = request.POST.get("container_number")
        container_type = request.POST.get("container_type", '40HQ/GP')
        customer_name = request.POST.get("customer_name")
        warehouse = request.POST.get("warehouse")
        order_type = request.POST.get("order_type", '转运')
        retrieval_destination_precise = request.POST.get("retrieval_destination_precise", warehouse)
        # 现在用户直接选择完整的仓库代码，所以不需要转换
        warehouse_code = warehouse
        warehouse_des = warehouse.split("-")[0]
        
        #更新基本信息
        customer = await sync_to_async(Customer.objects.get)(
            models.Q(zem_name=customer_name) | models.Q(accounting_name=customer_name)
        )
        created_at = datetime.now()
        #检查柜号是否重复，如果重复就重新起柜号名，这里重新起步报错是因为，这本来就是系统给随机起的
        is_modify_con = False
        try:
            existing_order = await sync_to_async(Order.objects.get)(
                container_number__container_number=container_number
            )
            if existing_order:
                container_number = await self._naming_container(customer_name)
                is_modify_con = True
        except ObjectDoesNotExist:
            pass

        weights = sum(float(weight) for weight in request.POST.getlist("total_weight"))
        pallets = sum(int(plt) for plt in request.POST.getlist("total_pallet"))
        order_id = str(
            uuid.uuid3(
                uuid.NAMESPACE_DNS,
                str(uuid.uuid4())
                + customer.zem_name
                + created_at.strftime("%Y-%m-%d %H:%M:%S"),
            )
        )
        retrieval_id = str(uuid.uuid3(uuid.NAMESPACE_DNS, order_id + container_number))
        offload_id = str(uuid.uuid3(uuid.NAMESPACE_DNS, order_id + order_type))

        container_data = {
            "container_number": container_number,
            "container_type": container_type,
            "weight_lbs": weights,
            "is_special_container": 'False',
            "is_expiry_guaranteed": 'False',
            "note": '',
        }
        container = Container(**container_data)
        await sync_to_async(container.save)()

        retrieval_data = {
            "retrieval_id": retrieval_id,
            "retrieval_destination_area": warehouse_des,
            'retrieval_destination_precise': retrieval_destination_precise,
            'retrieval_carrier': '自取',
            'target_retrieval_timestamp': created_at,
            'target_retrieval_timestamp_lower': created_at,
            'scheduled_at': created_at,
            'actual_retrieval_timestamp': created_at,
            'arrive_at': created_at,
            'arrive_at_destination': 'True',
            'empty_returned': 'True',
            'empty_returned_at': created_at,
        }
        retrieval = Retrieval(**retrieval_data)
        await sync_to_async(retrieval.save)()

        def generate_mbl(letter_length=4, digit_length=13):
            """前4位随机大写字母（不重复），后13位随机数字"""
            random_letters = ''.join(random.sample(string.ascii_uppercase, letter_length))
            random_digits = ''.join(random.choices(string.digits, k=digit_length))
            return random_letters + random_digits

        mbl = generate_mbl()
        vessel_id = str(
            uuid.uuid3(uuid.NAMESPACE_DNS, container_number + (mbl or ""))
        )
        etd = date.today()
        eta = date.today()
        vessel_data = {
            "vessel_id": vessel_id,
            "master_bill_of_lading": mbl,
            "vessel_etd": etd,  # 可为None
            "vessel_eta": eta,  # 必传，已通过前端验证
        }
        vessel = Vessel(**vessel_data)
        await sync_to_async(vessel.save)()

        offload_data = {
            "offload_id": offload_id,
            "offload_at": created_at,
            "offload_other_at": created_at,
            "offload_required": True ,
            'total_pallet': pallets,
        }
        offload = Offload(**offload_data)
        await sync_to_async(offload.save)()

        warehouse = await sync_to_async(ZemWarehouse.objects.get)(name=warehouse_code)
        order_data = {
            "order_id": order_id,
            "customer_name": customer,
            "created_at": created_at,
            "order_type": order_type,
            "container_number": container,
            "retrieval_id": retrieval,
            "vessel_id": vessel,
            "offload_id": offload,
            'warehouse': warehouse,
            'add_to_t49': 'True',
            "packing_list_updloaded": True,
            "unpacking_priority": 'P4',  #因为这是同行的货，都是卡派，默认就是P4，等到录完数据有约时，会自动判断改成P3
        }
        order = Order(**order_data)   
        await sync_to_async(order.save)()
        
        #然后要构建Packinglist和Pallet表
        order = await sync_to_async(
            Order.objects.select_related(
                "container_number", "offload_id", "vessel_id"
            ).get
        )(container_number__container_number=container_number)
        await self._create_packinglist(request,container_number,warehouse_code,order)
        context = {
            'is_modify_con':False,
            'is_save_con': True,
            'container_number': container_number,
        }
        return await self.handle_peer_po_creation(request,context)

    async def _create_packinglist(self, request:HttpRequest, container_number:str,warehouse_code:str,order:Order) -> None:
        destination_list = request.POST.getlist("destination")
        for idx, destination in enumerate(destination_list):
            if "WALMART" in destination.upper():
                parts = destination.split("-")
                destination_list[idx] = "Walmart-" + parts[1]
            else:
                destination_list[idx] = destination.upper().strip()
        # Generate PO_ID
        po_ids = []
        po_id_hash = {}
        seq_num = 1
        for dm, sm, dest in zip_longest(
                request.POST.getlist("delivery_method"),
                request.POST.getlist("shipping_mark"),
                destination_list,
                fillvalue='',
        ):
            po_id: str = ""
            po_id_seg: str = ""
            po_id_hkey: str = ""
            if dm in ["暂扣留仓(HOLD)", "暂扣留仓"]:
                po_id_hkey = f"{container_number}-{dm}-{dest}"
                po_id_seg = (
                    f"H{sm[-4:] if sm else ''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                )
            elif dm == "客户自提" or dest == "客户自提":
                po_id_hkey = f"{container_number}-{dm}-{dest}"
                po_id_seg = (
                    f"S{sm[-4:]}"
                    if sm
                    else f"S{''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                )
            else:
                po_id_hkey = f"{container_number}-{dm}-{dest}"
                po_id_seg = f"{DELIVERY_METHOD_CODE.get(dm, 'UN')}{dest.replace(' ', '').split('-')[-1]}"
            if po_id_hkey in po_id_hash:
                po_id = po_id_hash.get(po_id_hkey)
            else:
                container_tag = f"{container_number[:2].upper()}{container_number[-4:]}"

                random.seed(container_number[-4:])
                po_id = (
                    f"{container_tag}"
                    f"{''.join(random.choices(string.ascii_uppercase + string.digits, k=6))}"
                    f"{po_id_seg}"
                    f"{seq_num}"
                )
                po_id = re.sub(r"[\u4e00-\u9fff]", "", po_id)
                po_id_hash[po_id_hkey] = po_id
                seq_num += 1
            po_ids.append(po_id)
        del po_id_hash, po_id, po_id_seg, po_id_hkey
        
        fields = [
            request.POST.getlist("delivery_method"),
            request.POST.getlist("shipping_mark") or [''],
            request.POST.getlist("fba_id"),
            request.POST.getlist("ref_id"),
            destination_list,
            request.POST.getlist("total_pcs"),
            request.POST.getlist("total_weight"),
            [str(float(weight) * 2.20462) if weight and weight.strip() else '' for weight in request.POST.getlist("total_weight")],
            request.POST.getlist("total_cbm"),
            request.POST.getlist("total_pallet"),
            po_ids,
            request.POST.getlist("delivery_window_start") or [''],
            request.POST.getlist("delivery_window_end") or [''],
            ["public"] * max(len(request.POST.getlist("delivery_method") or []), 1)
        ]
        #填充空列和最长的长度相同
        max_length = max(len(field) for field in fields)
        padded_fields = []
        for field in fields:
            if len(field) < max_length:
                padded_fields.append(field + [''] * (max_length - len(field)))
            else:
                padded_fields.append(field)
        pl_data = zip(*padded_fields, strict=True)
        pl_data = list(zip(*padded_fields, strict=True))
        pl_to_create = [
            PackingList(
                container_number=order.container_number,
                delivery_method=d[0],
                shipping_mark=d[1].strip(),
                fba_id=d[2].strip(),
                ref_id=d[3].strip(),
                destination=d[4],
                pcs=int(float(d[5])),              
                total_weight_lbs=d[6],
                total_weight_kg=d[7],
                cbm=d[8],
                PO_ID=d[10],
                delivery_window_start = d[11] if d[11].strip() else None,
                delivery_window_end = d[12] if d[12].strip() else None,
                delivery_type=d[13],
            )
            for d in pl_data
        ]
        await sync_to_async(bulk_create_with_history)(pl_to_create, PackingList)

        #建完packinglist之后，再建pallet记录
        pallet_data = []
        for p in pl_data:
            pallet_data += await self._peer_split_pallet(order,int(p[5]),int(p[9]),float(p[8]),float(p[7]),p[4],p[0],p[13],p[1],p[2],p[3],p[10],warehouse_code,p[11],p[12])

        pallet_instances = [Pallet(**d) for d in pallet_data]
        await sync_to_async(bulk_create_with_history)(pallet_instances, Pallet)

    async def _peer_split_pallet(
        self,
        order: Order,
        p_a: int, #箱数
        n: int,  #板数
        c: float,
        w: float,
        destination: str,
        delivery_method: str,
        delivery_type: str,
        shipping_mark: str,
        fba_id: str,
        ref_id: str,
        po_id: str, 
        warehouse_code: str,
        dw_st:date | None = None,
        dw_end:date | None = None,      
        seed: int = 0,
    ) -> list[dict[str, Any]]:
        pallet_ids = [
            str(
                uuid.uuid3(
                    uuid.NAMESPACE_DNS, str(uuid.uuid4())  + str(i) + str(seed)
                )
            )
            for i in range(n)
        ]

        pallet_data_list = []
        pallet_pcs = [p_a // n for _ in range(n)]
        for i in range(p_a % n):
            pallet_pcs[i] += 1
        for i in range(n):
            cbm_loaded = c * pallet_pcs[i] / p_a
            weight_loaded = w * pallet_pcs[i] / p_a
            pallet_data_list.append(
                {
                    "container_number": order.container_number,
                    "destination": destination,
                    "delivery_method": delivery_method,
                    "delivery_type": delivery_type,
                    "pallet_id": pallet_ids[i],
                    "pcs": pallet_pcs[i],
                    "cbm": cbm_loaded,
                    "weight_lbs": weight_loaded,
                    "shipping_mark": shipping_mark if shipping_mark else "",
                    "fba_id": fba_id if fba_id else "",
                    "ref_id": ref_id if ref_id else "",
                    "abnormal_palletization": 'False',
                    "location": warehouse_code,
                    "PO_ID": po_id,
                    **({"delivery_window_start": dw_st} if dw_st else {}),
                    **({"delivery_window_end": dw_end} if dw_end else {})
                }
            )

        return pallet_data_list

            
    async def handle_update_delivery_type(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:

        # 处理PackingList
        batch_size = 10000
        queryset = PackingList.objects.filter(
            models.Q(delivery_type__isnull=True)
            | models.Q(delivery_type=None)
            | models.Q(delivery_type="None")
        ).order_by("id")
        total = await sync_to_async(queryset.count)()

        for start in range(0, total, batch_size):
            batch = await sync_to_async(list)(
                queryset[start : start + batch_size].values("id", "destination")
            )

            public_ids = [
                item["id"]
                for item in batch
                if (
                    re.fullmatch(r"^[A-Za-z]{4}\s*$", str(item["destination"]).strip())
                    or re.fullmatch(r"^[A-Za-z]{3}\s*\d$", str(item["destination"]).strip())
                    or re.fullmatch(
                        r"^[A-Za-z]{3}\s*\d\s*[A-Za-z]$", str(item["destination"]).strip()
                    )
                    or any(
                        kw.lower() in str(item["destination"]).lower()
                        for kw in {"walmart", "沃尔玛"}
                    )
                )
            ]

            # 批量更新
            if public_ids:
                await sync_to_async(
                    PackingList.objects.filter(id__in=public_ids).update
                )(delivery_type="public")
            other_ids = [item["id"] for item in batch if item["id"] not in public_ids]
            if other_ids:
                await sync_to_async(
                    PackingList.objects.filter(id__in=other_ids).update
                )(delivery_type="other")

        plt_size = 10000
        queryset = Pallet.objects.filter(
            models.Q(delivery_type__isnull=True)
            | models.Q(delivery_type=None)
            | models.Q(delivery_type="None")
        ).order_by("id")
        total = await sync_to_async(queryset.count)()

        for start in range(0, total, plt_size):
            batch_plt = await sync_to_async(list)(
                queryset[start : start + plt_size].values("id", "destination")
            )

            public_ids = [
                item["id"]
                for item in batch_plt
                if (
                    re.fullmatch(r"^[A-Za-z]{4}\s*$", str(item["destination"]).strip())
                    or re.fullmatch(r"^[A-Za-z]{3}\s*\d$", str(item["destination"]).strip())
                    or re.fullmatch(
                        r"^[A-Za-z]{3}\s*\d\s*[A-Za-z]$", str(item["destination"]).strip()
                    )
                    or any(
                        kw.lower() in str(item["destination"]).lower()
                        for kw in {"walmart", "沃尔玛"}
                    )
                )
            ]

            # 批量更新
            if public_ids:
                await sync_to_async(Pallet.objects.filter(id__in=public_ids).update)(
                    delivery_type="public"
                )
            other_ids = [
                item["id"] for item in batch_plt if item["id"] not in public_ids
            ]
            if other_ids:
                await sync_to_async(
                    PackingList.objects.filter(id__in=other_ids).update
                )(delivery_type="other")

        return await self.handle_order_management_container_get(request)

    async def handle_update_order_packing_list_info_post(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        '''更新Packing List信息'''
        container_number = request.POST.get("container_number")
        order = await sync_to_async(
            Order.objects.select_related(
                "container_number", "offload_id", "vessel_id"
            ).get
        )(container_number__container_number=container_number)
        container = order.container_number
        offload = order.offload_id
        if request.POST.get("source") == "order_management" and "pl_id" not in request.POST:
            validate_packing_list_import(offload)
        if (
            offload.offload_at and "pl_id" in request.POST
        ):  # 原本是offload.offload_at，但是打板后如果是上传的文件，是没有pl_id的
            updated_pl = []
            pl_ids = request.POST.getlist("pl_id")
            pl_id_idx_mapping = {int(pl_ids[i]): i for i in range(len(pl_ids))}
            packing_list = await sync_to_async(list)(
                PackingList.objects.filter(
                    container_number__container_number=container_number
                )
            )
            destination_list = request.POST.getlist("destination")
            for idx, destination in enumerate(destination_list):
                if "WALMART" in destination.upper():
                    parts = destination.split("-")
                    destination_list[idx] = "Walmart-" + parts[1]
                else:
                    destination_list[idx] = destination.upper().strip()
            for pl in packing_list:
                idx = pl_id_idx_mapping[pl.id]
                pl.delivery_method = request.POST.getlist("delivery_method")[idx]
                pl.delivery_type = request.POST.getlist("delivery_type")[idx]
                pl.shipping_mark = request.POST.getlist("shipping_mark")[idx].strip()
                pl.fba_id = request.POST.getlist("fba_id")[idx].strip()
                pl.ref_id = request.POST.getlist("ref_id")[idx].strip()
                pl.destination = destination_list[idx]
                pl.address = request.POST.getlist("address")[idx]
                pl.note = request.POST.getlist("note")[idx]
                pl.office_note = request.POST.getlist("office_note")[idx]
                long = request.POST.getlist("long")[idx]
                pl.long = Decimal(long) if long else None
                width = request.POST.getlist("width")[idx]
                pl.width = Decimal(width) if width else None

                height = request.POST.getlist("height")[idx]
                pl.height = Decimal(height) if height else None

                pl.express_number = request.POST.getlist("express_number")[idx]
                start_date_str = request.POST.getlist("delivery_window_start")[
                    idx
                ].strip()
                pl.delivery_window_start = (
                    parse_date(start_date_str) if start_date_str else None
                )
                end_date_str = request.POST.getlist("delivery_window_end")[idx].strip()
                pl.delivery_window_end = (
                    parse_date(end_date_str) if end_date_str else None
                )
                updated_pl.append(pl)
            await sync_to_async(bulk_update_with_history)(
                updated_pl,
                PackingList,
                fields=[
                    "delivery_method",
                    "delivery_type",
                    "shipping_mark",
                    "fba_id",
                    "ref_id",
                    "destination",
                    "address",
                    "note",
                    "office_note",
                    "long",
                    "width",
                    "height",
                    "express_number",
                    "delivery_window_start",
                    "delivery_window_end",
                ],
            )
        else:
            # 没打板的，才考虑，判断是否有快递，然后修改为P1等级
            destination_list = request.POST.getlist("destination")
            for idx, destination in enumerate(destination_list):
                if "WALMART" in destination.upper():
                    parts = destination.split("-")
                    destination_list[idx] = "Walmart-" + parts[1]
                else:
                    destination_list[idx] = destination.upper().strip()
            # Generate PO_ID
            po_ids = []
            po_id_hash = {}
            seq_num = 1
            for dm, dt, sm, dest in zip_longest(
                    request.POST.getlist("delivery_method"),
                    request.POST.getlist("delivery_type"),
                    request.POST.getlist("shipping_mark"),
                    destination_list,
                    fillvalue='',
            ):
                po_id: str = ""
                po_id_seg: str = ""
                po_id_hkey: str = ""
                if dm in ["暂扣留仓(HOLD)", "暂扣留仓"]:
                    if dt == "public":
                        po_id_hkey = f"{container_number}-{dm}-{dest}"
                    else:
                        po_id_hkey = f"{container_number}-{dm}-{dest}-{sm}"
                    po_id_seg = (
                        f"H{sm[-4:] if sm else ''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                    )
                elif dm == "客户自提" or dest == "客户自提":
                    if dt == "public":
                        po_id_hkey = f"{container_number}-{dm}-{dest}"
                    else:
                        po_id_hkey = f"{container_number}-{dm}-{dest}-{sm}"
                    po_id_seg = (
                        f"S{sm[-4:]}"
                        if sm
                        else f"S{''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                    )
                else:
                    if dt == "public":
                        po_id_hkey = f"{container_number}-{dm}-{dest}"
                    else:
                        po_id_hkey = f"{container_number}-{dm}-{dest}-{sm}"
                    po_id_seg = f"{DELIVERY_METHOD_CODE.get(dm, 'UN')}{dest.replace(' ', '').split('-')[-1]}"
                if po_id_hkey in po_id_hash:
                    po_id = po_id_hash.get(po_id_hkey)
                else:
                    container_tag = f"{container_number[:2].upper()}{container_number[-4:]}"

                    random.seed(container_number[-4:])
                    po_id = (
                        f"{container_tag}"
                        f"{''.join(random.choices(string.ascii_uppercase + string.digits, k=6))}"
                        f"{po_id_seg}"
                        f"{seq_num}"
                    )
                    po_id = re.sub(r"[\u4e00-\u9fff]", "", po_id)
                    po_id_hash[po_id_hkey] = po_id
                    seq_num += 1
                po_ids.append(po_id)
            del po_id_hash, po_id, po_id_seg, po_id_hkey
            total_weight_lbs_list = []
            for lbs_str in request.POST.getlist("total_weight_lbs"):
                if lbs_str.strip():  # 跳过空值
                    try:
                        total_weight_lbs_list.append(float(lbs_str))
                    except ValueError:
                        raise RuntimeError(f"无效的重量值: {lbs_str}，请输入数字")

            total_weight_lbs_sum = sum(total_weight_lbs_list)
            container = await sync_to_async(Container.objects.get)(
                container_number=container_number
            )
            container.weight_lbs = total_weight_lbs_sum  # 假设Container模型有weight_lbs字段
            await sync_to_async(container.save)()
            pl_data = zip_longest(
                request.POST.getlist("delivery_method"),
                request.POST.getlist("shipping_mark"),
                request.POST.getlist("fba_id"),
                request.POST.getlist("ref_id"),
                destination_list,
                request.POST.getlist("address"),
                request.POST.getlist("pcs"),
                request.POST.getlist("total_weight_kg"),
                request.POST.getlist("total_weight_lbs"),
                request.POST.getlist("cbm"),
                request.POST.getlist("note"),
                request.POST.getlist("office_note"),
                request.POST.getlist("long"),
                request.POST.getlist("width"),
                request.POST.getlist("height"),
                request.POST.getlist("express_number"),
                po_ids,
                request.POST.getlist("delivery_window_start"),
                request.POST.getlist("delivery_window_end"),
                request.POST.getlist("delivery_type"),
                fillvalue=""
            )

            def parse_decimal(value):
                if not value or str(value).strip() == "":
                    return None
                try:
                    return Decimal(str(value).strip())
                except InvalidOperation:
                    raise ValueError(f"无效的数值格式: {value}")

            pl_to_create = [
                PackingList(
                    container_number=container,
                    delivery_method=d[0],
                    shipping_mark=d[1].strip(),
                    fba_id=d[2].strip(),
                    ref_id=d[3].strip(),
                    destination=d[4],
                    address=d[5],
                    pcs=int(float(d[6])),
                    total_weight_kg=d[7],
                    total_weight_lbs=d[8],
                    cbm=d[9],
                    note=d[10],
                    office_note=d[11],
                    long=parse_decimal(d[12]),
                    width=parse_decimal(d[13]),
                    height=parse_decimal(d[14]),
                    express_number=d[15],
                    PO_ID=d[16],
                    delivery_window_start=d[17] if d[17].strip() else None,
                    delivery_window_end=d[18] if d[18].strip() else None,
                    delivery_type=d[19],
                )
                for d in pl_data
            ]

            await sync_to_async(replace_packing_list)(
                PackingList.objects.filter(container_number__container_number=container_number),
                pl_to_create,
            )
            # await sync_to_async(PackingList.objects.bulk_create)(pl_to_create)
            order.packing_list_updloaded = True
            await sync_to_async(order.save)()
            #每次更新pl清单，就判断柜子优先级
            await self._update_container_unpacking_priority(container_number)
        # 查找新建的pl，和现在的pocheck比较，如果内容没有变化，pocheck该记录不变，如果有变化就对应修改

        # 因为上面已经将新的packing_list存到表里，所以直接去pl表查
        packing_list = await sync_to_async(list)(
            PackingList.objects.filter(container_number__container_number=container)
        )
        po_checks = await sync_to_async(list)(
            PoCheckEtaSeven.objects.filter(container_number__container_number=container)
        )
        #如果这个柜子的pl都删了，那么pocheck也要都删掉
        if len(po_checks) == 0:
            # po_check没有这个柜子，直接新建
            for pl in packing_list:
                po_check_dict = {
                    "container_number": container,
                    "vessel_eta": order.vessel_id.vessel_eta,
                    "packing_list": pl,
                    "time_status": True,
                    "destination": pl.destination,
                    "fba_id": pl.fba_id,
                    "ref_id": pl.ref_id,
                    "shipping_mark": pl.shipping_mark,
                    # 其他的字段用默认值
                }
                new_obj = PoCheckEtaSeven(**po_check_dict)
                await sync_to_async(new_obj.save)()
        else:
            for pl in packing_list:
                # flag_num用来表示该pl是否在po_check中找到相同的记录，如果没找到，就在po_check新建这条，如果找到，就让po指向pl
                flag_num = 0
                for po in po_checks:
                    if (
                        (pl.shipping_mark == po.shipping_mark)
                        and (pl.fba_id == po.fba_id)
                        and (pl.ref_id == po.ref_id)
                        and (pl.fba_id == po.fba_id)
                        and (pl.destination == po.destination)
                    ):
                        flag_num = 1
                        # 这里的判断是因为，pl和po判断相同的标准是唛头fba和目的地ref，可能pl中有多条这三个条件相同给的
                        # 但是对于po_check表来说，是用来验证po的ref的，而且po_check只存了这三个关键信息表示pl，所以po_check无所谓指向具体的哪一条pl
                        # 只要唛头fba目的地ref相同就行了，所以这里，每次遇到第一个po和pl相同且po没有指向pl，就令po指向这条pl
                        check_packing_list = sync_to_async(
                            lambda: bool(po.packing_list) == 0
                        )
                        is_empty = await check_packing_list()
                        if is_empty:
                            po.packing_list = pl
                            await sync_to_async(po.save)()
                            break
                if flag_num == 0:
                    # 如果po_check表没有这条po，新建这一条
                    po_check_dict = {
                        "container_number": container,
                        "vessel_eta": (
                            order.vessel_id.vessel_eta.date()
                            if order.vessel_id.vessel_eta
                            else None
                        ),
                        "packing_list": pl,
                        "time_status": True,
                        "destination": pl.destination,
                        "fba_id": pl.fba_id,
                        "ref_id": pl.ref_id,
                        "shipping_mark": pl.shipping_mark,
                        # 其他的字段用默认值
                    }
                    new_obj = PoCheckEtaSeven(**po_check_dict)
                    await sync_to_async(new_obj.save)()

            try:
                criteria = models.Q(container_number__container_number=container)
                if packing_list:
                    criteria &= models.Q(packing_list=None)
                # 对于po_check没有指向pl的，就删除
                queryset = await sync_to_async(PoCheckEtaSeven.objects.filter)(criteria)
                for obj in await sync_to_async(list)(queryset):
                    # 对每个对象执行删除操作
                    await sync_to_async(obj.delete)()
            except PoCheckEtaSeven.DoesNotExist:
                raise ValueError("不存在")
        # 更新完pl之后，更新container的delivery_type
        # await self._confirm_delivery_type(container_number)
        types = set(pl.delivery_type for pl in packing_list if pl.delivery_type)
        new_type = types.pop() if len(types) == 1 else "mixed"
        container = await sync_to_async(Container.objects.get, thread_sensitive=True)(
            container_number=container_number
        )
        container.delivery_type = new_type
        await sync_to_async(container.save, thread_sensitive=True)()

        source = request.POST.get("source")
        if source == "order_management":
            mutable_get = request.GET.copy()
            mutable_get["container_number"] = container_number
            mutable_get["step"] = "container_info_supplement"
            request.GET = mutable_get
            return await self.handle_order_management_container_get(request)
        else:
            return await self.handle_order_basic_info_get()

    async def handle_update_order_packing_list_info_post_v1(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        '''订单列表-更新Packing List信息'''
        container_number = request.POST.get("container_number")
        order = await sync_to_async(
            Order.objects.select_related(
                "container_number", "offload_id", "vessel_id"
            ).get
        )(container_number__container_number=container_number)
        container = order.container_number
        operation = request.POST.get("operation", "update")

        def get_post_list(name):
            return request.POST.getlist(name)

        def clean_destination(destination):
            destination = (destination or "").strip()
            if "WALMART" in destination.upper():
                parts = destination.split("-")
                return "Walmart-" + parts[1] if len(parts) > 1 else destination
            return destination.upper()

        def parse_decimal(value):
            if not value or str(value).strip() == "":
                return None
            try:
                return Decimal(str(value).strip())
            except InvalidOperation:
                raise ValueError(f"无效的数值格式: {value}")

        def generate_po_ids(delivery_methods, delivery_type, shipping_marks, destinations):
            po_ids = []
            po_id_hash = {}
            seq_num = 1
            for dm, dt, sm, dest in zip_longest(
                delivery_methods, delivery_type, shipping_marks, destinations, fillvalue=""
            ):
                if dt == "public":
                    po_id_hkey = f"{container_number}-{dm}-{dest}"
                else:
                    po_id_hkey = f"{container_number}-{dm}-{dest}-{sm}"
                if dm in ["暂扣留仓(HOLD)", "暂扣留仓"]:
                    po_id_seg = (
                        f"H{sm[-4:] if sm else ''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                    )
                elif dm == "客户自提" or dest == "客户自提":
                    po_id_seg = (
                        f"S{sm[-4:]}"
                        if sm
                        else f"S{''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                    )
                else:
                    po_id_seg = f"{DELIVERY_METHOD_CODE.get(dm, 'UN')}{dest.replace(' ', '').split('-')[-1]}"

                if po_id_hkey in po_id_hash:
                    po_id = po_id_hash.get(po_id_hkey)
                else:
                    container_tag = f"{container_number[:2].upper()}{container_number[-4:]}"
                    random.seed(container_number[-4:])
                    po_id = (
                        f"{container_tag}"
                        f"{''.join(random.choices(string.ascii_uppercase + string.digits, k=6))}"
                        f"{po_id_seg}"
                        f"{seq_num}"
                    )
                    po_id = re.sub(r"[\u4e00-\u9fff]", "", po_id)
                    po_id_hash[po_id_hkey] = po_id
                    seq_num += 1
                po_ids.append(po_id)
            return po_ids

        selected_pl_ids = [
            int(pl_id)
            for pl_id in request.POST.getlist("is_packing_list_selected")
            if pl_id
        ]

        if operation == "delete":
            if not selected_pl_ids:
                raise ValueError("请先勾选需要删除的PackingList")
            await sync_to_async(
                PoCheckEtaSeven.objects.filter(
                    packing_list_id__in=selected_pl_ids,
                    container_number__container_number=container_number,
                ).delete
            )()
            await sync_to_async(
                PackingList.objects.filter(
                    id__in=selected_pl_ids,
                    container_number__container_number=container_number,
                ).delete
            )()
        elif operation == "add":
            destination_list = [
                clean_destination(dest) for dest in get_post_list("add_destination")
            ]
            po_ids = generate_po_ids(
                get_post_list("add_delivery_method"),
                get_post_list("add_delivery_type"),
                get_post_list("add_shipping_mark"),
                destination_list,
            )
            pl_data = zip_longest(
                get_post_list("add_delivery_method"),
                get_post_list("add_shipping_mark"),
                get_post_list("add_fba_id"),
                get_post_list("add_ref_id"),
                destination_list,
                get_post_list("add_address"),
                get_post_list("add_pcs"),
                get_post_list("add_total_weight_kg"),
                get_post_list("add_total_weight_lbs"),
                get_post_list("add_cbm"),
                get_post_list("add_note"),
                get_post_list("add_office_note"),
                get_post_list("add_long"),
                get_post_list("add_width"),
                get_post_list("add_height"),
                get_post_list("add_express_number"),
                po_ids,
                get_post_list("add_delivery_window_start"),
                get_post_list("add_delivery_window_end"),
                get_post_list("add_delivery_type"),
                fillvalue="",
            )
            pl_to_create = [
                PackingList(
                    container_number=container,
                    delivery_method=d[0],
                    shipping_mark=d[1].strip(),
                    fba_id=d[2].strip(),
                    ref_id=d[3].strip(),
                    destination=d[4],
                    address=d[5],
                    pcs=int(float(d[6])),
                    total_weight_kg=d[7],
                    total_weight_lbs=d[8],
                    cbm=d[9],
                    note=d[10],
                    office_note=d[11],
                    long=parse_decimal(d[12]),
                    width=parse_decimal(d[13]),
                    height=parse_decimal(d[14]),
                    express_number=d[15],
                    PO_ID=d[16],
                    delivery_window_start=parse_date(d[17]) if d[17].strip() else None,
                    delivery_window_end=parse_date(d[18]) if d[18].strip() else None,
                    delivery_type=d[19],
                )
                for d in pl_data
                if str(d[6]).strip()
            ]
            if not pl_to_create:
                raise ValueError("请填写需要添加的PackingList")
            await sync_to_async(bulk_create_with_history)(pl_to_create, PackingList)
            order.packing_list_updloaded = True
            await sync_to_async(order.save)()
        else:
            pl_ids = selected_pl_ids
            if not pl_ids:
                raise ValueError("请先勾选需要更新的PackingList")
            pl_id_idx_mapping = {pl_id: idx for idx, pl_id in enumerate(pl_ids)}
            packing_list = await sync_to_async(list)(
                PackingList.objects.filter(
                    id__in=pl_ids,
                    container_number__container_number=container_number,
                )
            )
            destination_list = [
                clean_destination(dest) for dest in get_post_list("destination")
            ]
            po_ids = generate_po_ids(
                get_post_list("delivery_method"),
                get_post_list("delivery_type"),
                get_post_list("shipping_mark"),
                destination_list,
            )
            updated_pl = []
            for pl in packing_list:
                idx = pl_id_idx_mapping[pl.id]
                pl.delivery_method = get_post_list("delivery_method")[idx]
                pl.delivery_type = get_post_list("delivery_type")[idx]
                pl.shipping_mark = get_post_list("shipping_mark")[idx].strip()
                pl.fba_id = get_post_list("fba_id")[idx].strip()
                pl.ref_id = get_post_list("ref_id")[idx].strip()
                pl.destination = destination_list[idx]
                pl.address = get_post_list("address")[idx]
                pl.pcs = int(float(get_post_list("pcs")[idx]))
                pl.total_weight_kg = get_post_list("total_weight_kg")[idx]
                pl.total_weight_lbs = get_post_list("total_weight_lbs")[idx]
                pl.cbm = get_post_list("cbm")[idx]
                pl.note = get_post_list("note")[idx]
                pl.office_note = get_post_list("office_note")[idx]
                pl.long = parse_decimal(get_post_list("long")[idx])
                pl.width = parse_decimal(get_post_list("width")[idx])
                pl.height = parse_decimal(get_post_list("height")[idx])
                pl.express_number = get_post_list("express_number")[idx]
                pl.PO_ID = po_ids[idx]
                start_date_str = get_post_list("delivery_window_start")[idx].strip()
                pl.delivery_window_start = (
                    parse_date(start_date_str) if start_date_str else None
                )
                end_date_str = get_post_list("delivery_window_end")[idx].strip()
                pl.delivery_window_end = (
                    parse_date(end_date_str) if end_date_str else None
                )
                updated_pl.append(pl)
            await sync_to_async(bulk_update_with_history)(
                updated_pl,
                PackingList,
                fields=[
                    "delivery_method",
                    "delivery_type",
                    "shipping_mark",
                    "fba_id",
                    "ref_id",
                    "destination",
                    "address",
                    "pcs",
                    "total_weight_kg",
                    "total_weight_lbs",
                    "cbm",
                    "note",
                    "office_note",
                    "long",
                    "width",
                    "height",
                    "express_number",
                    "PO_ID",
                    "delivery_window_start",
                    "delivery_window_end",
                ],
            )
            for pl in updated_pl:
                await sync_to_async(
                    PoCheckEtaSeven.objects.filter(packing_list=pl).update
                )(
                    destination=pl.destination,
                    fba_id=pl.fba_id,
                    ref_id=pl.ref_id,
                    shipping_mark=pl.shipping_mark,
                )

        packing_list = await sync_to_async(list)(
            PackingList.objects.filter(container_number__container_number=container_number)
        )
        if operation == "add":
            existing_po_pl_ids = set(
                await sync_to_async(list)(
                    PoCheckEtaSeven.objects.filter(
                        container_number__container_number=container_number,
                        packing_list__isnull=False,
                    ).values_list("packing_list_id", flat=True)
                )
            )
            for pl in packing_list:
                if pl.id not in existing_po_pl_ids:
                    await sync_to_async(PoCheckEtaSeven.objects.create)(
                        container_number=container,
                        vessel_eta=order.vessel_id.vessel_eta,
                        packing_list=pl,
                        time_status=True,
                        destination=pl.destination,
                        fba_id=pl.fba_id,
                        ref_id=pl.ref_id,
                        shipping_mark=pl.shipping_mark,
                    )

        container.weight_lbs = sum(float(pl.total_weight_lbs or 0) for pl in packing_list)
        delivery_types = set(pl.delivery_type for pl in packing_list if pl.delivery_type)
        container.delivery_type = delivery_types.pop() if len(delivery_types) == 1 else "mixed"
        await sync_to_async(container.save)()
        await self._update_container_unpacking_priority(container_number)

        source = request.POST.get("source")
        if source == "order_management":
            mutable_get = request.GET.copy()
            mutable_get["container_number"] = container_number
            mutable_get["step"] = "container_info_supplement"
            request.GET = mutable_get
            return await self.handle_order_management_container_get(request)
        return await self.handle_order_basic_info_get()

        if (
                (offload.offload_at or offload.offload_other_at) and "pl_id" in request.POST
        ):
            updated_pl = []
            pl_ids = request.POST.getlist("pl_id")
            pl_id_idx_mapping = {int(pl_ids[i]): i for i in range(len(pl_ids))}
            packing_list = await sync_to_async(list)(
                PackingList.objects.filter(
                    container_number__container_number=container_number
                )
            )
            destination_list = request.POST.getlist("destination")
            for idx, destination in enumerate(destination_list):
                if "WALMART" in destination.upper():
                    parts = destination.split("-")
                    destination_list[idx] = "Walmart-" + parts[1]
                else:
                    destination_list[idx] = destination.upper().strip()
            for pl in packing_list:
                idx = pl_id_idx_mapping[pl.id]
                pl.delivery_method = request.POST.getlist("delivery_method")[idx]
                pl.delivery_type = request.POST.getlist("delivery_type")[idx]
                pl.shipping_mark = request.POST.getlist("shipping_mark")[idx].strip()
                pl.fba_id = request.POST.getlist("fba_id")[idx].strip()
                pl.ref_id = request.POST.getlist("ref_id")[idx].strip()
                pl.destination = destination_list[idx]
                pl.address = request.POST.getlist("address")[idx]
                pl.note = request.POST.getlist("note")[idx]
                pl.office_note = request.POST.getlist("office_note")[idx]
                long = request.POST.getlist("long")[idx]
                pl.long = Decimal(long) if long else None
                width = request.POST.getlist("width")[idx]
                pl.width = Decimal(width) if width else None

                height = request.POST.getlist("height")[idx]
                pl.height = Decimal(height) if height else None

                pl.express_number = request.POST.getlist("express_number")[idx]
                start_date_str = request.POST.getlist("delivery_window_start")[
                    idx
                ].strip()
                pl.delivery_window_start = (
                    parse_date(start_date_str) if start_date_str else None
                )
                end_date_str = request.POST.getlist("delivery_window_end")[idx].strip()
                pl.delivery_window_end = (
                    parse_date(end_date_str) if end_date_str else None
                )
                updated_pl.append(pl)
            await sync_to_async(bulk_update_with_history)(
                updated_pl,
                PackingList,
                fields=[
                    "delivery_method",
                    "delivery_type",
                    "shipping_mark",
                    "fba_id",
                    "ref_id",
                    "destination",
                    "address",
                    "note",
                    "office_note",
                    "long",
                    "width",
                    "height",
                    "express_number",
                    "delivery_window_start",
                    "delivery_window_end",
                ],
            )
        else:
            # 没打板的，才考虑，判断是否有快递，然后修改为P1等级
            await sync_to_async(
                PackingList.objects.filter(
                    container_number__container_number=container_number
                ).delete
            )()
            destination_list = request.POST.getlist("destination")
            for idx, destination in enumerate(destination_list):
                if "WALMART" in destination.upper():
                    parts = destination.split("-")
                    destination_list[idx] = "Walmart-" + parts[1]
                else:
                    destination_list[idx] = destination.upper().strip()
            # Generate PO_ID
            po_ids = []
            po_id_hash = {}
            seq_num = 1
            for dm, sm, dest in zip_longest(
                    request.POST.getlist("delivery_method"),
                    request.POST.getlist("shipping_mark"),
                    destination_list,
                    fillvalue='',
            ):
                po_id: str = ""
                po_id_seg: str = ""
                po_id_hkey: str = ""
                if dm in ["暂扣留仓(HOLD)", "暂扣留仓"] and dt == "public":
                    po_id_hkey = f"{container_number}-{dm}-{dest}"
                    po_id_seg = (
                        f"H{sm[-4:] if sm else ''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                    )
                elif dm in ["暂扣留仓(HOLD)", "暂扣留仓"] and dt == "other":
                    po_id_hkey = f"{container_number}-{dm}-{dest}-{sm}"
                    po_id_seg = (
                        f"H{sm[-4:] if sm else ''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                    )
                elif dm == "客户自提" or dest == "客户自提" and dt == "public":
                    po_id_hkey = f"{container_number}-{dm}-{dest}"
                    po_id_seg = (
                        f"S{sm[-4:]}"
                        if sm
                        else f"S{''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                    )
                elif dm == "客户自提" or dest == "客户自提" and dt == "other":
                    po_id_hkey = f"{container_number}-{dm}-{dest}-{sm}"
                    po_id_seg = (
                        f"S{sm[-4:]}"
                        if sm
                        else f"S{''.join(random.choices(string.ascii_letters.upper() + string.digits, k=6))}"
                    )
                else:
                    if dt == "public":
                        po_id_hkey = f"{container_number}-{dm}-{dest}"
                    else:
                        po_id_hkey = f"{container_number}-{dm}-{dest}-{sm}"
                    po_id_seg = f"{DELIVERY_METHOD_CODE.get(dm, 'UN')}{dest.replace(' ', '').split('-')[-1]}"
                if po_id_hkey in po_id_hash:
                    po_id = po_id_hash.get(po_id_hkey)
                else:
                    container_tag = f"{container_number[:2].upper()}{container_number[-4:]}"

                    random.seed(container_number[-4:])
                    po_id = (
                        f"{container_tag}"
                        f"{''.join(random.choices(string.ascii_uppercase + string.digits, k=6))}"
                        f"{po_id_seg}"
                        f"{seq_num}"
                    )
                    po_id = re.sub(r"[\u4e00-\u9fff]", "", po_id)
                    po_id_hash[po_id_hkey] = po_id
                    seq_num += 1
                po_ids.append(po_id)
            del po_id_hash, po_id, po_id_seg, po_id_hkey
            total_weight_lbs_list = []
            for lbs_str in request.POST.getlist("total_weight_lbs"):
                if lbs_str.strip():  # 跳过空值
                    try:
                        total_weight_lbs_list.append(float(lbs_str))
                    except ValueError:
                        raise RuntimeError(f"无效的重量值: {lbs_str}，请输入数字")

            total_weight_lbs_sum = sum(total_weight_lbs_list)
            container = await sync_to_async(Container.objects.get)(
                container_number=container_number
            )
            container.weight_lbs = total_weight_lbs_sum  # 假设Container模型有weight_lbs字段
            await sync_to_async(container.save)()
            pl_data = zip_longest(
                request.POST.getlist("delivery_method"),
                request.POST.getlist("shipping_mark"),
                request.POST.getlist("fba_id"),
                request.POST.getlist("ref_id"),
                destination_list,
                request.POST.getlist("address"),
                request.POST.getlist("pcs"),
                request.POST.getlist("total_weight_kg"),
                request.POST.getlist("total_weight_lbs"),
                request.POST.getlist("cbm"),
                request.POST.getlist("note"),
                request.POST.getlist("office_note"),
                request.POST.getlist("long"),
                request.POST.getlist("width"),
                request.POST.getlist("height"),
                request.POST.getlist("express_number"),
                po_ids,
                request.POST.getlist("delivery_window_start"),
                request.POST.getlist("delivery_window_end"),
                request.POST.getlist("delivery_type"),
                fillvalue=""
            )

            def parse_decimal(value):
                if not value or str(value).strip() == "":
                    return None
                try:
                    return Decimal(str(value).strip())
                except InvalidOperation:
                    raise ValueError(f"无效的数值格式: {value}")

            pl_to_create = [
                PackingList(
                    container_number=container,
                    delivery_method=d[0],
                    shipping_mark=d[1].strip(),
                    fba_id=d[2].strip(),
                    ref_id=d[3].strip(),
                    destination=d[4],
                    address=d[5],
                    pcs=int(float(d[6])),
                    total_weight_kg=d[7],
                    total_weight_lbs=d[8],
                    cbm=d[9],
                    note=d[10],
                    office_note=d[11],
                    long=parse_decimal(d[12]),
                    width=parse_decimal(d[13]),
                    height=parse_decimal(d[14]),
                    express_number=d[15],
                    PO_ID=d[16],
                    delivery_window_start=d[17] if d[17].strip() else None,
                    delivery_window_end=d[18] if d[18].strip() else None,
                    delivery_type=d[19],
                )
                for d in pl_data
            ]

            await sync_to_async(bulk_create_with_history)(pl_to_create, PackingList)
            # await sync_to_async(PackingList.objects.bulk_create)(pl_to_create)
            order.packing_list_updloaded = True
            await sync_to_async(order.save)()
            #每次更新pl清单，就判断柜子优先级
            await self._update_container_unpacking_priority(container_number)
        # 查找新建的pl，和现在的pocheck比较，如果内容没有变化，pocheck该记录不变，如果有变化就对应修改

        # 因为上面已经将新的packing_list存到表里，所以直接去pl表查
        packing_list = await sync_to_async(list)(
            PackingList.objects.filter(container_number__container_number=container)
        )
        po_checks = await sync_to_async(list)(
            PoCheckEtaSeven.objects.filter(container_number__container_number=container)
        )
        #如果这个柜子的pl都删了，那么pocheck也要都删掉
        if len(po_checks) == 0:
            # po_check没有这个柜子，直接新建
            for pl in packing_list:
                po_check_dict = {
                    "container_number": container,
                    "vessel_eta": order.vessel_id.vessel_eta,
                    "packing_list": pl,
                    "time_status": True,
                    "destination": pl.destination,
                    "fba_id": pl.fba_id,
                    "ref_id": pl.ref_id,
                    "shipping_mark": pl.shipping_mark,
                    # 其他的字段用默认值
                }
                new_obj = PoCheckEtaSeven(**po_check_dict)
                await sync_to_async(new_obj.save)()
        else:
            for pl in packing_list:
                # flag_num用来表示该pl是否在po_check中找到相同的记录，如果没找到，就在po_check新建这条，如果找到，就让po指向pl
                flag_num = 0
                for po in po_checks:
                    if (
                        (pl.shipping_mark == po.shipping_mark)
                        and (pl.fba_id == po.fba_id)
                        and (pl.ref_id == po.ref_id)
                        and (pl.fba_id == po.fba_id)
                        and (pl.destination == po.destination)
                    ):
                        flag_num = 1
                        # 这里的判断是因为，pl和po判断相同的标准是唛头fba和目的地ref，可能pl中有多条这三个条件相同给的
                        # 但是对于po_check表来说，是用来验证po的ref的，而且po_check只存了这三个关键信息表示pl，所以po_check无所谓指向具体的哪一条pl
                        # 只要唛头fba目的地ref相同就行了，所以这里，每次遇到第一个po和pl相同且po没有指向pl，就令po指向这条pl
                        check_packing_list = sync_to_async(
                            lambda: bool(po.packing_list) == 0
                        )
                        is_empty = await check_packing_list()
                        if is_empty:
                            po.packing_list = pl
                            await sync_to_async(po.save)()
                            break
                if flag_num == 0:
                    # 如果po_check表没有这条po，新建这一条
                    po_check_dict = {
                        "container_number": container,
                        "vessel_eta": (
                            order.vessel_id.vessel_eta.date()
                            if order.vessel_id.vessel_eta
                            else None
                        ),
                        "packing_list": pl,
                        "time_status": True,
                        "destination": pl.destination,
                        "fba_id": pl.fba_id,
                        "ref_id": pl.ref_id,
                        "shipping_mark": pl.shipping_mark,
                        # 其他的字段用默认值
                    }
                    new_obj = PoCheckEtaSeven(**po_check_dict)
                    await sync_to_async(new_obj.save)()

            try:
                criteria = models.Q(container_number__container_number=container)
                if packing_list:
                    criteria &= models.Q(packing_list=None)
                # 对于po_check没有指向pl的，就删除
                queryset = await sync_to_async(PoCheckEtaSeven.objects.filter)(criteria)
                for obj in await sync_to_async(list)(queryset):
                    # 对每个对象执行删除操作
                    await sync_to_async(obj.delete)()
            except PoCheckEtaSeven.DoesNotExist:
                raise ValueError("不存在")
        # 更新完pl之后，更新container的delivery_type
        # await self._confirm_delivery_type(container_number)
        types = set(pl.delivery_type for pl in packing_list if pl.delivery_type)
        new_type = types.pop() if len(types) == 1 else "mixed"
        container = await sync_to_async(Container.objects.get, thread_sensitive=True)(
            container_number=container_number
        )
        container.delivery_type = new_type
        await sync_to_async(container.save, thread_sensitive=True)()

        source = request.POST.get("source")
        if source == "order_management":
            mutable_get = request.GET.copy()
            mutable_get["container_number"] = container_number
            mutable_get["step"] = "container_info_supplement"
            request.GET = mutable_get
            return await self.handle_order_management_container_get(request)
        else:
            return await self.handle_order_basic_info_get()

    async def _confirm_delivery_type(self, container_number: str) -> None:
        packing_list = await sync_to_async(list)(
            PackingList.objects.filter(
                container_number__container_number=container_number
            )
        )
        public_ids = []
        other_ids = []

        for item in packing_list:
            destination = str(item.destination)
            dest_clean = str(destination).strip()
            is_public = (
                re.fullmatch(r"^[A-Za-z]{4}\s*$", dest_clean)
                or re.fullmatch(r"^[A-Za-z]{3}\s*\d$", dest_clean)
                or re.fullmatch(r"^[A-Za-z]{3}\s*\d\s*[A-Za-z]$", dest_clean)
                or any(
                    kw.lower() in dest_clean.lower() for kw in {"walmart", "沃尔玛"}
                )
            )

            if is_public:
                public_ids.append(item.id)
            else:
                other_ids.append(item.id)
        if public_ids:
            await sync_to_async(PackingList.objects.filter(id__in=public_ids).update)(
                delivery_type="public"
            )

        if other_ids:
            await sync_to_async(PackingList.objects.filter(id__in=other_ids).update)(
                delivery_type="other"
            )

    def _process_destination(self, destination_origin):
        """处理目的地字符串"""
        def clean_all_spaces(s):
            if not s:  # 处理None/空字符串
                return ""
            # 匹配所有空格类型：
            # \xa0 非中断空格 | \u3000 中文全角空格 | \s 普通空格/制表符/换行等
            import re
            cleaned = re.sub(r'[\xa0\u3000\s]+', '', str(s))
            return cleaned
        
        destination_origin = str(destination_origin)

        # 匹配模式：按"改"或"送"分割，分割符放在第一组的末尾
        if "改" in destination_origin or "送" in destination_origin:
            # 找到第一个"改"或"送"的位置
            first_change_pos = min(
                (destination_origin.find(char) for char in ["改", "送"] 
                if destination_origin.find(char) != -1),
                default=-1
            )
            
            if first_change_pos != -1:
                # 第一部分：到第一个"改"或"送"（包含分隔符）
                first_part = destination_origin[:first_change_pos + 1]
                # 第二部分：剩下的部分
                second_part = destination_origin[first_change_pos + 1:]
                
                # 处理第一部分：按"-"分割取后面的部分
                if "-" in first_part:
                    first_result = first_part.split("-", 1)[1]
                else:
                    first_result = first_part
                
                # 处理第二部分：按"-"分割取后面的部分
                if "-" in second_part:
                    second_result = second_part.split("-", 1)[1]
                else:
                    second_result = second_part
                
                return clean_all_spaces(first_result), clean_all_spaces(second_result)
            else:
                raise ValueError(first_change_pos)
        
        # 如果不包含"改"或"送"或者没有找到
        # 只处理第二部分（假设第一部分为空）
        if "-" in destination_origin:
            second_result = destination_origin.split("-", 1)[1]
        else:
            second_result = destination_origin
        
        return None, clean_all_spaces(second_result)

    def _find_compre_matching_regions(
        self,
        plts_by_destination: dict,
        combina_fee: dict,
        container_type,
        total_cbm_sum: float,
        combina_threshold: int,
    ) -> dict:
        matching_regions = defaultdict(float)  # 各区的cbm总和
        destination_matches = set()           # 组合柜的仓点
        non_combina_dests = set()             # 非组合柜的仓点
        dest_cbm_list = []                    # 临时存储初筛组合柜内的cbm和匹配信息
        sum_des = set()
        price_display = defaultdict(set)
        for plts in plts_by_destination:
            sum_des.add(plts["destination"])
            if "UPS" in plts["destination"]:
                non_combina_dests.add("UPS")
                continue

            destination_str = plts["destination"]
            destination_origin, destination = self._process_destination(destination_str)
            dest = destination.replace("沃尔玛", "").split("-")[-1].strip()
            
            cbm = plts["total_cbm"]
            if cbm == 0:
                non_combina_dests.add(dest)
                continue
            matched = False

            # 遍历所有区域和location
            for region, fee_data_list in combina_fee.items():
                for fee_data in fee_data_list:
                    if dest in fee_data["location"]:
                        price_display[region].add(dest)
                        matching_regions[region] += cbm
                        matched = True
                        # 记录下来，方便后续排序
                        dest_cbm_list.append({"dest": dest, "cbm": cbm})
                        destination_matches.add(dest)

            if not matched:
                non_combina_dests.add(dest)
        # 阈值处理：如果组合柜仓点超过限制，就只保留前 N 个 cbm 最大的
        if len(destination_matches) > combina_threshold:
            sorted_dests = sorted(dest_cbm_list, key=lambda x: x["cbm"], reverse=True)
            destination_matches = {item["dest"] for item in sorted_dests[:combina_threshold]}
            for item in sorted_dests[combina_threshold:]:
                non_combina_dests.add(item["dest"])
        combina_dests = {}
        for region, dests_in_region in price_display.items():
            # 取交集：只保留既在该区域又在 destination_matches 中的仓点
            matched_dests = dests_in_region.intersection(destination_matches)
            if matched_dests:  # 只添加非空的区域
                combina_dests[region] = list(matched_dests)
        # 返回精简后的结构
        return {
            "matching_regions": matching_regions,     # 各区的CBM总和
            "combina_dests": combina_dests,     # 组合柜仓点 set
            "non_combina_dests": non_combina_dests,   # 非组合柜仓点 set
        }

    def find_matching_regions(
        self, plts_by_destination: dict, combina_fee: dict
    ) -> dict:
        non_combina_dests = set()
        price_display = defaultdict(set)

        for plts in plts_by_destination:
            if "UPS" in plts["destination"]:
                # 如果包含UPS，不需要显示细节，就显示UPS就可以了，张楠提
                non_combina_dests.add("UPS")
                continue
            dest = plts["destination"]
            dest = dest.replace("沃尔玛", "").split("-")[-1].strip()
            matched = False
            # 遍历所有区域和location
            for region, fee_data_list in combina_fee.items():
                for fee_data in fee_data_list:
                    if dest in fee_data["location"]:
                        price_display[region].add(dest)
                        matched = True

            # 记录匹配结果
            if not matched:
                non_combina_dests.add(dest)  # 未匹配的仓点
        combina_dests = {k: list(v) for k, v in price_display.items()}
        return  {
            "combina_dests": combina_dests,
            "non_combina_dests": non_combina_dests,
        }

    async def handle_check_order_type_destination(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        orders = await sync_to_async(list)(
            Order.objects.filter(~models.Q(order_type="直送"))
            .select_related("container_number")  # 优化查询性能
            .values_list("container_number__container_number", flat=True)
            .distinct()  # 确保柜号唯一
        )

        matched_containers = []

        for container_number in orders:
            destinations = await sync_to_async(
                lambda: list(
                    PackingList.objects.filter(
                        container_number__container_number=container_number
                    )
                    .values_list("destination", flat=True)
                    .distinct()
                )
            )()
            if len(destinations) == 1:
                matched_containers.append(container_number)
        request.abnormal_container = matched_containers
        return await self.handle_order_management_container_get(request)

    async def handle_check_destination(self, request: HttpRequest) -> tuple[Any, Any]:
        container_number = request.POST.get("container_number")
        vessel_etd = await sync_to_async(
            Order.objects.values_list("vessel_id__vessel_etd", flat=True).get
        )(container_number__container_number=container_number)
        if not vessel_etd:
            mutable_get = request.GET.copy()
            mutable_get["container_number"] = container_number
            request.GET = mutable_get
            template, context = await self.handle_order_management_container_get(request)
            context["check_destination_error"] = "清补充ETD后再尝试"
            return template, context
        # 准备参数
        # 找组合柜报价
        matched_regions = await self._is_combina(container_number)
        # 非组合柜区域
        request.non_combina_region = matched_regions["non_combina_dests"]
        # 组合柜区域
        request.combina_region = matched_regions["combina_dests"]
        request.is_combina = matched_regions["is_combina"]
        request.quotation_file = matched_regions["quotation_file"]
        return await self.handle_order_management_container_get(request)

    async def _is_combina(self, container_number: str) -> bool:
        container = await sync_to_async(Container.objects.get)(container_number=container_number)
        order = await sync_to_async(
            lambda: Order.objects.select_related("retrieval_id", "vessel_id","customer_name")
                .get(container_number__container_number=container_number)
        )()
        customer = order.customer_name
        customer_name = customer.zem_name
        # 从报价表找+客服录的数据
        warehouse = order.retrieval_id.retrieval_destination_area
        vessel_etd = order.vessel_id.vessel_etd

        container_type = container.container_type
        is_combina = True
        has_pallet = True
        #  基础数据统计
        plts = await sync_to_async(
            lambda: Pallet.objects.filter(
                container_number__container_number=container_number
            ).aggregate(
                unique_destinations=Count("destination", distinct=True),
                total_weight=Sum("weight_lbs"),
                total_cbm=Sum("cbm"),
                total_pallets=Count("id"),
            )
        )()
        if plts['total_pallets'] == 0:
            has_pallet = False
            plts = await sync_to_async(
                lambda: PackingList.objects.filter(
                    container_number__container_number=container_number
                ).aggregate(
                    unique_destinations=Count("destination", distinct=True),
                    total_weight=Sum("total_weight_lbs"),
                    total_cbm=Sum("cbm"),
                    total_pallets=Coalesce(
                        Round(
                            Cast(Sum("cbm"), output_field=FloatField()) / 1.8,
                            output_field=IntegerField()
                        ),
                        0  # 默认值，当Sum("cbm")为None时设为0
                    )
                )
            )()
        plts["total_cbm"] = round(plts["total_cbm"], 2)
        plts["total_weight"] = round(plts["total_weight"], 2)
        # 获取匹配的报价表
        matching_quotation = await sync_to_async(
            lambda: QuotationMaster.objects.filter(
                effective_date__lte=vessel_etd,
                is_user_exclusive=True,
                exclusive_user=customer_name,
                quote_type='receivable',
            ).order_by("-effective_date").first()
        )()
        
        if not matching_quotation:
            matching_quotation = await sync_to_async(
                lambda: QuotationMaster.objects.filter(
                    effective_date__lte=vessel_etd,
                    is_user_exclusive=False,
                    quote_type='receivable',
                ).order_by("-effective_date").first()
            )()
        if matching_quotation:
            quotation_file = matching_quotation.filename
        else:
            quotation_file = '未找到对应报价表'
        
        # 获取费用详情
        stipulate = await sync_to_async(
            lambda: FeeDetail.objects.get(
                quotation_id=matching_quotation.id, fee_type="COMBINA_STIPULATE"
            ).details
        )()
        
        combina_fee = await sync_to_async(
            lambda: FeeDetail.objects.get(
                quotation_id=matching_quotation.id, fee_type=f"{warehouse}_COMBINA"
            ).details
        )()
        if isinstance(combina_fee, str):
            combina_fee = json.loads(combina_fee)

        # 看是否超出组合柜限定仓点,NJ/SAV是14个
        warehouse_specific_key = f'{warehouse}_max_mixed'
        if warehouse_specific_key in stipulate.get("global_rules", {}):
            combina_threshold = stipulate["global_rules"][warehouse_specific_key]["default"]
        else:
            combina_threshold = stipulate["global_rules"]["max_mixed"]["default"]

        warehouse_specific_key1 = f'{warehouse}_bulk_threshold'
        if warehouse_specific_key1 in stipulate.get("global_rules", {}):
            uncombina_threshold = stipulate["global_rules"][warehouse_specific_key1]["default"]
        else:
            uncombina_threshold = stipulate["global_rules"]["bulk_threshold"]["default"]
        
        if plts["unique_destinations"] > uncombina_threshold:
            container.account_order_type = "转运"
            container.non_combina_reason = (
                f"总仓点超过{uncombina_threshold}个"
            )
            await sync_to_async(container.save)()
            is_combina = False # 不是组合柜

        # 按区域统计
        if has_pallet:
            plts_by_destination = await sync_to_async(
                lambda: list(Pallet.objects.filter(
                    container_number__container_number=container_number
                ).values("destination").annotate(total_cbm=Sum("cbm")))
            )()
        else:
            plts_by_destination = await sync_to_async(
                lambda: list(PackingList.objects.filter(
                    container_number__container_number=container_number
                ).values("destination").annotate(total_cbm=Sum("cbm")))
            )()
        total_cbm_sum = sum(item["total_cbm"] for item in plts_by_destination)
        # 区分组合柜区域和非组合柜区域
        container_type_temp = 0 if container_type == "40HQ/GP" else 1
        matched_regions = self._find_compre_matching_regions(
            plts_by_destination, combina_fee, container_type_temp, total_cbm_sum, combina_threshold
        )
        
        # 判断是否混区，False表示满足混区条件
        is_mix = await self.is_mixed_region(
            matched_regions["matching_regions"], warehouse, vessel_etd
        )
        if is_mix:
            container.account_order_type = "转运"
            container.non_combina_reason = "混区不符合标准"
            await sync_to_async(container.save)()
            is_combina = False
        # 非组合柜区域
        non_combina_region_count = matched_regions["non_combina_dests"]
        # 组合柜区域
        combina_region_count = matched_regions["combina_dests"]

        
        if len(non_combina_region_count) + len(combina_region_count)> uncombina_threshold:
            # 当非组合柜的区域数量超出时，不能按转运组合
            container.account_order_type = "转运"
            container.non_combina_reason = "总仓点的数量不符合标准"
            await sync_to_async(container.save)()
            is_combina = False
        if is_combina and len(non_combina_region_count) > uncombina_threshold - combina_threshold:
            container.account_order_type = "转运"
            container.non_combina_reason = "非组合柜区域超过限制"
            await sync_to_async(container.save)()
            is_combina = False
        if is_combina:
            container.account_order_type = "转运组合"
            container.non_combina_reason = ""
            await sync_to_async(container.save)()
            
        return {
            "combina_dests": combina_region_count,
            "non_combina_dests": non_combina_region_count,
            "is_combina": is_combina,
            "quotation_file": quotation_file,
        }
    
    async def is_mixed_region(self, matched_regions, warehouse, vessel_etd) -> bool:
        regions = list(matched_regions.keys())
        # LA仓库的特殊规则：CDEF区不能混
        if warehouse == "LA":
            if vessel_etd.year > 2025: 
                return False
            if vessel_etd.month > 7 or (
                vessel_etd.month == 7 and vessel_etd.day >= 15
            ):  # 715之后没有混区限制
                return False
            if len(regions) <= 1:  # 只有一个区，就没有混区的情况
                return False
            if set(regions) == {"A区", "B区"}:  # 如果只有A区和B区，也满足混区规则
                return False
            return True
        # 其他仓库无限制
        return False
    
    async def handle_cancel_notification(self, request: HttpRequest) -> tuple[Any, Any]:
        container_number = request.POST.get("container_number")
        # 查询order表的contain_number
        order = await sync_to_async(Order.objects.get)(
            models.Q(container_number__container_number=container_number)
        )
        order.cancel_notification = True
        order.cancel_time = datetime.now()
        await sync_to_async(order.save)()
        # 如果取消预报了，po_check也要做对应处理，但是怕可能会有取消预报后又不想取消的情况，现在不在po_check表删除，把vessel_eta改成2024/1/2
        orders = await sync_to_async(list)(
            PoCheckEtaSeven.objects.filter(
                container_number__container_number=container_number
            )
        )
        try:
            for o in orders:
                o.vessel_eta = datetime(2024, 1, 2)
                await sync_to_async(o.save)()
        except PoCheckEtaSeven.DoesNotExist:
            pass
        mutable_get = request.GET.copy()
        mutable_get["container_number"] = container_number
        mutable_get["step"] = "cancel_notification"
        request.GET = mutable_get
        return await self.handle_order_management_container_get(request)
    
    async def handle_peer_upload_template_other_post(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        #同行的货，上传文件，包括柜号、目的地、派送方式、唛头、详细情况、CBM、件数、板数、重量(lbs)、重量(kg)
        form = UploadFileForm(request.POST, request.FILES)
        if form.is_valid():
            file = request.FILES["file"]
            df = pd.read_excel(file)
            # 删除空行
            df = df.dropna(how='all') 
            
            # 定义新模板的列名
            required_columns = ['目的地', '派送方式', '详细情况', 'CBM', '件数', '板数']
            weight_columns = ['重量(lbs)', '重量(kg)']
            optional_columns = ['柜号', '唛头']
            
            # 检查必需列是否存在
            missing_columns = [col for col in required_columns if col not in df.columns]
            if missing_columns:
                raise ValueError(f"数据表中缺少以下必需列：{missing_columns}。请检查数据文件格式。")
            
            # 检查重量列至少有一个
            if not any(col in df.columns for col in weight_columns):
                raise ValueError(f"数据表中必须包含至少一个重量列：{weight_columns}")
            
            # 检查必填项是否有空值
            null_mask = df[required_columns].isnull().any(axis=1)
            if null_mask.any():
                # 找出有空值的行
                error_rows = df[null_mask]
                error_count = len(error_rows)
                
                # 构建详细的错误信息
                error_details = []
                for index, row in error_rows.iterrows():
                    empty_cells = []
                    for col in required_columns:
                        if pd.isnull(row[col]):
                            empty_cells.append(f"第{index + 1}行『{col}』")
                    
                    if empty_cells:
                        error_details.append("、".join(empty_cells))
                
                error_message = (
                    f"发现 {error_count} 行数据存在空值：\n"
                    f"{chr(10).join(error_details)}\n"
                    f"请补充完整数据后再继续处理。"
                )
                raise ValueError(error_message)
            
            # 处理派送方式：空值默认设为"卡车派送"，并检查取值是否合法
            valid_delivery_methods = ['卡车派送', '客户自提', 'UPS', 'FEDEX', '暂扣留仓(HOLD)']
            delivery_errors = []
            for index, row in df.iterrows():
                method = str(row.get('派送方式', '')).strip()
                if not method:
                    # 空值默认设为"卡车派送"
                    df.at[index, '派送方式'] = '卡车派送'
                elif method not in valid_delivery_methods:
                    delivery_errors.append(f"第{index + 1}行派送方式『{method}』不合法，请使用：{valid_delivery_methods}")
            
            if delivery_errors:
                raise ValueError("\n".join(delivery_errors))
            
            df = df.replace(np.nan, '')
            
            # 处理重量列转换
            def process_weights(row):
                lbs_col = '重量(lbs)'
                kg_col = '重量(kg)'
                
                # 获取两个重量的值
                lbs_value = row.get(lbs_col, '')
                kg_value = row.get(kg_col, '')
                
                # 提取纯数字的辅助函数
                def extract_number(val):
                    if pd.isna(val) or val == '':
                        return None
                    val_str = str(val).strip()
                    numbers = re.findall(r'[\d,]+\.?\d*', val_str)
                    if numbers:
                        num_str = numbers[0].replace(',', '')
                        return float(num_str)
                    return None
                
                lbs = extract_number(lbs_value)
                kg = extract_number(kg_value)
                
                final_lbs = None
                final_kg = None
                
                # 转换公式：1 kg = 2.20462 lbs
                if lbs is None and kg is not None:
                    # 有kg没有lbs，kg转成lbs
                    final_lbs = kg * 2.20462
                    final_kg = kg
                elif kg is None and lbs is not None:
                    # 有lbs没有kg，lbs转成kg
                    final_lbs = lbs
                    final_kg = lbs / 2.20462
                elif lbs is not None and kg is not None:
                    # 两个都有，以lbs为准，kg由lbs计算得出
                    final_lbs = lbs
                    final_kg = lbs / 2.20462
                else:
                    # 两个都没有（理论上不会到这里，因为前面检查了）
                    raise ValueError(f"第{row.name + 1}行重量列必须填写一个")
                
                return pd.Series([round(final_lbs, 2), round(final_kg, 2)])
            
            # 应用重量处理，同时得到lbs和kg
            df[['total_weight', 'total_weight_kg']] = df.apply(process_weights, axis=1)
            
            # 定义邮编到仓库代码的映射，新增91730和91748
            ZIPCODE_TO_WAREHOUSE = {
                '07001': 'NJ-07001',
                '31326': 'SAV-31326',
                '91761': 'LA-91761',
                '91730': 'LA-91730',
                '91748': 'LA-91748',
            }
            
            #字符串类型的去掉前后空格
            for col in df.columns:
                try:
                    df[col] = df[col].str.strip()
                except AttributeError:
                    continue
            
            # 处理柜号
            container_number = None
            if '柜号' in df.columns:
                container_numbers = df['柜号'].replace('', pd.NA).dropna().unique()
                container_numbers = container_numbers.tolist()
                if len(container_numbers) > 1:
                    raise ValueError(f"'柜号'列有多个不同的值：{container_numbers}。请确保所有行的柜号相同。")
                elif len(container_numbers) == 1:
                    container_number = container_numbers[0]
                    if await Container.objects.filter(container_number=container_number).aexists():
                        raise ValueError('柜号重复，请核实')
            
            # 重命名列
            df = df.rename(columns={
                '目的地': 'destination',
                '派送方式': 'delivery_method',
                '唛头': 'mark',
                '详细情况': 'details',
                'CBM': 'total_cbm',
                '件数': 'total_pcs',
                '板数': 'total_pallet',
            })
            
            # 如果没提供柜号，自动生成（和原方法一样）
            if not container_number:
                customer_name = None
                container_number = await self._naming_container(customer_name)
            
            # 准备订单数据
            orders = df.to_dict('records')
            
            # 构建context
            context = {
                'orders': orders,
                'container_number': container_number,
                'customer_name': None,
                'warehouse': None,
                'peer_customer': self.peer_customer,
            }
            
            # 返回给其他页面模板
            return await self.handle_peer_po_creation_other(request, context)
        else:
            raise ValueError(f"invalid file format!")
        
    async def handle_peer_upload_template_post(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        #同行的货，上传文件，包括收货地址、柜号、州代码、板数、FBA、REF、PO、重量、CBM、件数、客户名
        form = UploadFileForm(request.POST, request.FILES)
        if form.is_valid():
            file = request.FILES["file"]
            df = pd.read_excel(file)
            df = df.rename(columns=PACKING_LIST_TEMP_COL_MAPPING)
            # 删除空行
            df = df.dropna(how='all') 
            #除柜号外，缺值报错并提醒，不核实FBA是因为沃尔玛的可以没有FBA
            columns_to_check = ['收货地址', '板数', 'PO号码', '重量(lbs)', 'CBM', '件数']
            #缺了这些列也报错
            missing_columns = [col for col in columns_to_check if col not in df.columns]
            if missing_columns:
                raise ValueError(f"数据表中缺少以下必需列：{missing_columns}。请检查数据文件格式。")
            null_mask = df[columns_to_check].isnull().any(axis=1)
            if null_mask.any():
                # 找出有空值的行
                error_rows = df[null_mask]
                error_count = len(error_rows)
                
                # 构建详细的错误信息
                error_details = []
                for index, row in error_rows.iterrows():
                    empty_cells = []
                    for col in columns_to_check:
                        if pd.isnull(row[col]):
                            empty_cells.append(f"第{index + 1}行『{col}』")
                    
                    if empty_cells:
                        error_details.append("、".join(empty_cells))
                
                error_message = (
                    f"发现 {error_count} 行数据存在空值：\n"
                    f"{chr(10).join(error_details)}\n"
                    f"请补充完整数据后再继续处理。"
                )
                raise ValueError(error_message)
            df = df.replace(np.nan, '')
            
            # 处理重量列：转换lbs到kg，并提取纯数字
            if '重量(lbs)' in df.columns:
                def convert_weight(weight_value):
                    if pd.isna(weight_value) or weight_value == '':
                        return weight_value
                    
                    weight_str = str(weight_value).strip()
                    
                    # 检查是否包含 lbs（不区分大小写）
                    if 'kg' in weight_str.lower():
                        # 提取数字部分（处理逗号分隔的千分位）
                        numbers = re.findall(r'[\d,]+\.?\d*', weight_str)
                        if numbers:
                            # 移除逗号并转换为浮点数
                            num_str = numbers[0].replace(',', '')
                            lbs_value = float(num_str)
                            # lbs 转 kg：除以 2.20462
                            kg_value = lbs_value * 2.20462
                            return round(kg_value, 2)
                        else:
                            return weight_value
                    else:
                        # 没有 lbs，提取纯数字部分
                        numbers = re.findall(r'[\d,]+\.?\d*', weight_str)
                        if numbers:
                            # 移除逗号并转换为数字
                            num_str = numbers[0].replace(',', '')
                            return float(num_str) if '.' in num_str else int(num_str)
                        else:
                            return weight_value
                
                df['重量(lbs)'] = df['重量(lbs)'].apply(convert_weight)
            
            # 定义邮编到仓库代码的映射
            ZIPCODE_TO_WAREHOUSE = {
                '07001': 'NJ-07001',
                '31326': 'SAV-31326',
                '91761': 'LA-91761',
            }
            
            if '接货仓库' in df.columns:
                def process_warehouse(warehouse_value):
                    if pd.isna(warehouse_value) or warehouse_value == '':
                        return warehouse_value
                    
                    warehouse_str = str(warehouse_value).strip()
                    
                    # 提取数字部分（邮编）
                    numbers = re.findall(r'\d+', warehouse_str)
                    
                    if numbers:
                        # 取第一个找到的数字作为邮编
                        zipcode = numbers[0]
                        
                        # 检查是否在映射表中
                        if zipcode in ZIPCODE_TO_WAREHOUSE:
                            # 返回格式化的仓库名：代码-邮编
                            return f"{ZIPCODE_TO_WAREHOUSE[zipcode]}"
                        else:
                            # 不在映射表中，抛出异常
                            raise ValueError(f"接货仓库列中的邮编 '{zipcode}' 无法识别。请使用以下邮编：{', '.join(ZIPCODE_TO_WAREHOUSE.keys())}，或直接输入完整的仓库名（如 NJ-07001）")
                    else:
                        # 如果没有提取到数字，检查是否已经是完整格式（如 NJ-07001）
                        if '-' in warehouse_str and any(part.isdigit() for part in warehouse_str.split('-')):
                            # 可能是完整格式，直接返回
                            return warehouse_str
                        else:
                            # 既没有邮编也不是完整格式，抛出异常
                            raise ValueError(f"接货仓库列中的值 '{warehouse_str}' 无法识别。请输入邮编（如 07001）或完整仓库名（如 NJ-07001）")
                
                # 应用处理函数到接货仓库列
                try:
                    df['接货仓库'] = df['接货仓库'].apply(process_warehouse)
                except ValueError as e:
                    # 重新抛出异常，保持错误信息清晰
                    raise ValueError(f"接货仓库格式错误：{str(e)}")
            
            ZIPCODE_TO_DESTINATION = {
                '07001': 'NJ-07001',
                '31326': 'SAV-31326',
                '91761': 'LA-91761',
            }
            
            if '收货地址' in df.columns:
                def process_destination(destination_value):
                    if pd.isna(destination_value) or destination_value == '':
                        return destination_value
                    
                    destination_str = str(destination_value).strip()
                    
                    # 检查收货地址长度是否超过18个字符
                    if len(destination_str) > 18:
                        raise ValueError(f"收货地址列中的值 '{destination_str}' 字符超过18个，请修改！")
                    else:
                        return destination_str                                 
                # 应用处理函数到收货地址列
                try:
                    df['收货地址'] = df['收货地址'].apply(process_destination)
                except ValueError as e:
                    # 重新抛出异常，保持错误信息清晰
                    raise ValueError(f"收货地址格式错误：{str(e)}")
                
            #字符串类型的去掉前后空格
            for col in df.columns:
                try:
                    df[col] = df[col].str.strip()
                except AttributeError:
                    continue
            df = df.rename(columns={
                '接货仓库': 'warehouses',
                '柜号': 'container_number',
                '客户名': 'customer_name', 
                '件数': 'total_pcs',
                '重量(lbs)': 'total_weight',
                'CBM': 'total_cbm',
                'FBA号码': 'fba_id',
                'PO号码': 'ref_id',
                '收货地址': 'destination',
                '板数': 'total_pallet',
                '最早派送时间': 'delivery_window_start',
                '最晚派送时间': 'delivery_window_end',
            })
            # 仓库由用户手动选择，不再从表格中读取
            # 这里仍然处理接货仓库列，因为货物信息列表需要显示这个数据
            # 但不使用它来设置warehouse变量
            warehouse = None

            customer_names = df['customer_name'].dropna().unique()
            if len(customer_names) > 1:
                raise ValueError(f"'客户名'列有多个不同的值：{customer_names}。请确保所有行的客户名相同。")
            elif len(customer_names) == 1:
                customer_name = customer_names[0]
            else:
                #客户名不提供就在前端自己选，给定选项
                customer_name = None
            
            container_numbers = df['container_number'].replace('', pd.NA).dropna().unique()
            container_numbers = container_numbers.tolist()
            if len(container_numbers) > 1:
                raise ValueError(f"'柜号'列有多个不同的值：{container_numbers}。请确保所有行的柜号相同。")
            elif len(container_numbers) == 1:
                container_number = container_numbers[0]
                if await Container.objects.filter(container_number=container_number).aexists():
                    raise ValueError('柜号重复，请核实')
                
            else:
                #如果没提供柜号，就自动给一个，是客户名+7个数字，如果没给客户名，就在前端选完客户名之后再加这7个数字
                container_number = await self._naming_container(customer_name)
            orders = df.to_dict('records')
            for order in orders:
                for col in ['delivery_window_start', 'delivery_window_end']:
                    if col in order and pd.isna(order[col]):
                        order[col] = None
            context = {
                'orders': orders,
                'container_number': container_number,
                'customer_name': customer_name,
                'warehouse': warehouse,
                'peer_customer': self.peer_customer,
            }
            return await self.handle_peer_po_creation(request,context)
        else:
            raise ValueError(f"invalid file format!")
        
    async def _naming_container(self,customer_name:str) -> str:
        '''同行货物生成柜号逻辑'''
        max_attempts=10
        attempt = 0
        while attempt < max_attempts:
            random_num = ''.join(random.choices('0123456789', k=7))
            if customer_name:
                name_str = str(customer_name).strip()
                prefix = (name_str[:4].upper().replace(' ', '').replace('-', '')).ljust(4, 'X')              
                container_number = prefix + random_num
            else:
                container_number = random_num
            if not await Container.objects.filter(container_number=container_number).aexists():
                return  container_number
            attempt += 1
        else:
            raise ValueError('尝试十次，柜号始终重复')

    async def handle_upload_template_post(
        self, request: HttpRequest
    ) -> tuple[Any, Any]:
        source = request.POST.get("source")
        context = None
        if source == "order_management":
            mutable_get = request.GET.copy()
            mutable_get["container_number"] = request.POST.get("container_number")
            request.GET = mutable_get
            _, context = await self.handle_order_management_container_get(request)
            validate_packing_list_import(context["selected_order"].offload_id)
        form = UploadFileForm(request.POST, request.FILES, required=True)
        if form.is_valid():
            file = request.FILES["file"]
            df = pd.read_excel(file)
            df = df.rename(columns=PACKING_LIST_TEMP_COL_MAPPING)
            df = df.dropna(
                how="all",
                subset=[c for c in df.columns if c not in ["delivery_method", "note"]],
            )  # 除了delivery_method和note，删除其他列为空的
            df = df.replace(np.nan, "")
            df = df.reset_index(drop=True)
            if df["cbm"].isna().sum():  # 检查这几个字段是否为空，为空就报错
                raise ValueError(f"cbm number N/A error!")
            if (
                df["total_weight_lbs"].isna().sum()
                and df["total_weight_kg"].isna().sum()
            ):
                raise ValueError(f"weight number N/A error!")
            if df["pcs"].isna().sum():
                raise ValueError(f"boxes number N/A error!")
            for idx, row in df.iterrows():  # 转换单位
                if row["total_weight_kg"] and not row["total_weight_lbs"]:
                    df.loc[idx, "total_weight_lbs"] = round(
                        df.loc[idx, "total_weight_kg"] * 2.20462, 2
                    )
            df["destination"] = df["destination"].str.strip()
            # 通过正则判断是否是公仓，公仓就是public，否则就是other
            df["delivery_type"] = df["destination"].apply(
                lambda x: "public" if self.is_public_destination(x) else "other"
            )
            # model_fields获取pl模型的所有字段名
            model_fields = [field.name for field in PackingList._meta.fields]
            col = [c for c in df.columns if c in model_fields]
            pl_data = df[col].to_dict("records")
            for data in pl_data:
                if pd.isna(data["delivery_window_start"]):
                    data["delivery_window_start"] = None
                if pd.isna(data["delivery_window_end"]):
                    data["delivery_window_end"] = None
            packing_list = [PackingList(**data) for data in pl_data]
        else:
            raise ValueError(f"invalid file format!")
        if source == "order_management":
            context["packing_list"] = packing_list
            return self.template_order_details_pl, context
        else:
            _, context = await self.handle_order_supplemental_info_get(request)
            context["packing_list"] = packing_list
            return self.template_order_create_supplement_pl_tab, context

    def clean_hidden_chars(self, s: str) -> str:
        """
        清洗字符串中的零宽字符(\u200c/\u200b)、全角空格、不可见控制符
        """
        if not s:
            return ""
        # 转成字符串（防止非字符串类型）+ 去除首尾普通空格
        s_str = str(s).strip()
        # 正则匹配所有隐藏排版字符，替换为空
        hidden_pattern = re.compile(r'[\u200b\u200c\u200d\u00a0\u202f]+')
        cleaned_str = hidden_pattern.sub('', s_str)
        return cleaned_str

    def is_public_destination(self, destination):
        # ========== 第一步：先清洗隐藏字符（核心修复） ==========
        dest_clean = self.clean_hidden_chars(destination)

        # ========== 第二步：原有判断逻辑（仅优化1个冗余判定） ==========
        # ❶ 优化点：clean_hidden_chars返回的一定是字符串，无需再判断isinstance
        if not dest_clean:  # 空字符串直接判定为非公共仓
            return False
        if "自提" in dest_clean:
            return False
        pattern1 = r"^[A-Za-z]{3}\s*\d$"
        if re.match(pattern1, dest_clean):  # 3个字母+空格+1个数字是公仓
            return True
        pattern2 = r"^[A-Za-z]{3}\s*\d\s*[A-Za-z]$"  # 3个字母+空格+1个数字+字母是公仓
        if re.match(pattern2, dest_clean):
            return True
        pattern3 = r"^[A-Za-z]{4}\s*$"  # 包含4个字母是公仓
        if re.fullmatch(pattern3, dest_clean):
            return True
        keywords = {"walmart", "沃尔玛", "UPS", "FEDEX"}
        destination_lower = dest_clean.lower()
        return any(keyword.lower() in destination_lower for keyword in keywords)

    async def handle_download_template_post(self) -> HttpResponse:
        file_path = (
            Path(__file__)
            .parent.parent.parent.resolve()
            .joinpath("templates/export_file/packing_list_template.xlsx")
        )
        if not os.path.exists(file_path):
            raise Http404("File does not exist")
        with open(file_path, "rb") as file:
            response = HttpResponse(
                file.read(),
                content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )
            response["Content-Disposition"] = (
                f'attachment; filename="zem_packing_list_template.xlsx"'
            )
            return response

    async def handle_delete_order_post(self, request: HttpRequest) -> tuple[Any, Any]:
        selected_orders = json.loads(request.POST.get("selectedOrders", "[]"))
        selected_orders = list(set(selected_orders))
        # 在这里进行订单删除操作，例如：
        for order_number in selected_orders:
            await sync_to_async(
                Order.objects.filter(
                    container_number__container_number=order_number
                ).delete
            )()
        start_date_eta = request.POST.get("start_date_eta")
        end_date_eta = request.POST.get("end_date_eta")
        start_date_etd = (
            request.POST.get("start_date_etd")
            if request.POST.get("start_date_etd")
            and request.POST.get("start_date_etd") != "None"
            else ""
        )
        end_date_etd = (
            request.POST.get("end_date_etd")
            if request.POST.get("end_date_etd")
            and request.POST.get("end_date_etd") != "None"
            else ""
        )
        return await self.handle_order_management_list_get(
            start_date_eta, end_date_eta, start_date_etd, end_date_etd
        )

    async def _user_authenticate(self, request: HttpRequest):
        if await sync_to_async(lambda: request.user.is_authenticated)():
            return True
        return False

    def _parse_tzinfo(self, s: str | None) -> str:
        if not s:
            return "America/New_York"
        elif "NJ" in s.upper():
            return "America/New_York"
        elif "SAV" in s.upper():
            return "America/New_York"
        elif "LA" in s.upper():
            return "America/Los_Angeles"
        else:
            return "America/New_York"

    def _parse_ts(self, ts: str, tzinfo: str) -> str:
        ts_naive = datetime.fromisoformat(ts)
        tz = pytz.timezone(tzinfo)
        ts = tz.localize(ts_naive).astimezone(timezone.utc)
        return ts.strftime("%Y-%m-%d %H:%M:%S")
