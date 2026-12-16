import json
import random
import re
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any, Dict, List

import numpy as np
from django.utils import timezone
from asgiref.sync import sync_to_async
from dateutil.relativedelta import relativedelta
from django.apps import apps
from django.contrib.auth.models import User
from django.core.exceptions import ObjectDoesNotExist
from django.db.models import Case, Count, FloatField, Model, Q, Sum, F
from django.db.models.functions import Cast, TruncMonth
from django.http import Http404, HttpRequest, HttpResponse, HttpResponseForbidden
from django.shortcuts import render
from django.views import View
from django.db import models

from warehouse.models.packing_list import PackingList
from warehouse.models.pallet import Pallet
from warehouse.models.quotation_master import QuotationMaster
from warehouse.models.container import Container
from warehouse.models.fee_detail import FeeDetail
from warehouse.models.customer import Customer
from warehouse.models.fleet_shipment_pallet import FleetShipmentPallet
from warehouse.models.invoice import Invoice, InvoiceItem
from warehouse.models.invoicev2 import Invoicev2, InvoiceStatusv2, InvoiceItemv2
from warehouse.models.invoice_details import InvoiceDelivery
from warehouse.models.order import Order
from warehouse.models.shipment import Shipment
from warehouse.models.retrieval import HistoricalRetrieval, Retrieval
from warehouse.models.maersk_price_rate import MaerskPriceRate
from warehouse.models.shipment_bindlog import ShipmentBindingLog
from warehouse.utils.constants import MODEL_CHOICES


class OrderQuantity(View):
    template_shipment = "statistics/order_quantity.html"
    template_historical = "statistics/historical.html"
    template_profit = "statistics/profit.html"
    template_cbm_analysis = "statistics/cbm_analysis.html"
    template_delivery_cost_status = "statistics/delivery_cost_status.html"
    template_timeliness_statistics = "statistics/delivery_timeliness_statistics.html"
    template_maersk_rate = "statistics/maersk_rate.html"
    template_shipment_binding_log = "statistics/shipment_binding_log.html"
    area_options = {"NJ": "NJ", "SAV": "SAV", "LA": "LA"}

    async def get(self, request: HttpRequest, **kwargs) -> HttpResponse:
        step = request.GET.get("step", None)
        print('order_quantity GET STEP',step)
        if step == "maersk_rate":
            # 获取所有MaerskPriceRate记录
            maersk_rates = await sync_to_async(list)(MaerskPriceRate.objects.all())
            # 获取所有客户信息
            customers = await sync_to_async(list)(Customer.objects.all())
            context = {
                "maersk_rates": maersk_rates,
                "customers": customers
            }
            return await sync_to_async(render)(request, self.template_maersk_rate, context)
        elif step == "historical_query":
            context = {"model_choices": MODEL_CHOICES}
            return await sync_to_async(render)(
                request, self.template_historical, context
            )
        elif step == "historical_sp_selection":
            template, context = await self.handle_order_historical_get(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "shipment_binding_log":
            context = {}
            return await sync_to_async(render)(
                request, self.template_shipment_binding_log, context
            )
        elif step == "profit_analysis":
            if not await self._validate_user_profit(request.user):
                return HttpResponseForbidden(
                    "You are not authenticated to access this page!"
                )
            customers = await sync_to_async(list)(Customer.objects.all())
            customers = {c.zem_name: c.id for c in customers}
            customers["----"] = None
            customers = {"----": None, **customers}
            context = {"area_options": self.area_options, "customers": customers}
            return await sync_to_async(render)(request, self.template_profit, context)
        elif step == "cbm_analysis":
            customers = await sync_to_async(list)(Customer.objects.all())
            customers = {c.zem_name: c.id for c in customers}
            customers["----"] = None
            customers = {"----": None, **customers}
            context = {"area_options": self.area_options, "customers": customers}
            return await sync_to_async(render)(request, self.template_cbm_analysis, context)
        elif step == "delivery_timeliness_analysis":
            if not await self._validate_user_profit(request.user):
                return HttpResponseForbidden(
                    "You are not authenticated to access this page!"
                )
            customers = await sync_to_async(list)(Customer.objects.all())
            customers = {c.zem_name: c.id for c in customers}
            customers["----"] = None
            customers = {"----": None, **customers}
            warehouse = request.GET.get("warehouse", "")
            context = {"area_options": self.area_options, "customers": customers, "warehouse": warehouse}
            return await sync_to_async(render)(request, self.template_timeliness_statistics, context)
        elif step == "delivery_timeliness":
            if not await self._validate_user_profit(request.user):
                return HttpResponseForbidden(
                    "You are not authenticated to access this page!"
                )
            customers = await sync_to_async(list)(Customer.objects.all())
            customers = {c.zem_name: c.id for c in customers}
            customers["----"] = None
            customers = {"----": None, **customers}
            context = {"area_options": self.area_options, "customers": customers}
            return await sync_to_async(render)(request, self.template_delivery_cost_status, context)
        elif step == "maersk_rate":
            if not await self._validate_user_profit(request.user):
                return HttpResponseForbidden(
                    "You are not authenticated to access this page!"
                )
            customers = await sync_to_async(list)(Customer.objects.all())
            customers = {c.zem_name: c.id for c in customers}
            customers["----"] = None
            customers = {"----": None, **customers}
            context = {"area_options": self.area_options, "customers": customers}
            return await sync_to_async(render)(request, self.template_maersk_rate, context)
        else:
            if not await self._validate_user_group(request.user):
                return HttpResponseForbidden(
                    "You are not authenticated to access this page!"
                )
            customers = await sync_to_async(list)(Customer.objects.all())
            customers = {c.zem_name: c.id for c in customers}
            customers["----"] = None
            customers = {"----": None, **customers}
            context = {"area_options": self.area_options, "customers": customers}
            return await sync_to_async(render)(request, self.template_shipment, context)

    async def post(self, request: HttpRequest) -> HttpResponse:

        step = request.POST.get("step")
        print('order_quantity POST STEP',step)
        if step == "maersk_rate_add":
            # 处理新增MaerskPriceRate记录
            is_user_exclusive = request.POST.get("is_user_exclusive") == "on"
            exclusive_user = request.POST.get("exclusive_user")
            effective_date = request.POST.get("effective_date")
            increase_percentage = request.POST.get("increase_percentage")
            
            # 验证必填字段
            if not effective_date or not increase_percentage:
                maersk_rates = await sync_to_async(list)(MaerskPriceRate.objects.all())
                customers = await sync_to_async(list)(Customer.objects.all())
                context = {
                    "maersk_rates": maersk_rates,
                    "customers": customers,
                    "error": "请填写所有必填字段"
                }
                return await sync_to_async(render)(request, self.template_maersk_rate, context)
            
            # 自动生成rate_id
            # 获取当前最大的id值，然后自增1
            max_rate = await sync_to_async(lambda: MaerskPriceRate.objects.order_by('-id').first())()
            if max_rate:
                new_id = max_rate.id + 1
            else:
                new_id = 1
            rate_id = f"R{new_id:05d}"
            
            # 创建新记录
            try:
                new_rate = MaerskPriceRate(
                    rate_id=rate_id,
                    is_user_exclusive=is_user_exclusive,
                    exclusive_user=exclusive_user if is_user_exclusive else None,
                    effective_date=datetime.strptime(effective_date, "%Y-%m-%d"),
                    increase_percentage=float(increase_percentage)
                )
                await sync_to_async(new_rate.save)()
            except Exception as e:
                maersk_rates = await sync_to_async(list)(MaerskPriceRate.objects.all())
                customers = await sync_to_async(list)(Customer.objects.all())
                context = {
                    "maersk_rates": maersk_rates,
                    "customers": customers,
                    "error": f"创建失败：{str(e)}"
                }
                return await sync_to_async(render)(request, self.template_maersk_rate, context)
            
            # 重新获取所有记录并返回
            maersk_rates = await sync_to_async(list)(MaerskPriceRate.objects.all())
            customers = await sync_to_async(list)(Customer.objects.all())
            context = {
                "maersk_rates": maersk_rates,
                "customers": customers,
                "success": "创建成功"
            }
            return await sync_to_async(render)(request, self.template_maersk_rate, context)
        elif step == "maersk_rate_delete":
            # 处理删除MaerskPriceRate记录
            rate_id = request.POST.get("rate_id")
            
            if not rate_id:
                maersk_rates = await sync_to_async(list)(MaerskPriceRate.objects.all())
                customers = await sync_to_async(list)(Customer.objects.all())
                context = {
                    "maersk_rates": maersk_rates,
                    "customers": customers,
                    "error": "请提供要删除的记录ID"
                }
                return await sync_to_async(render)(request, self.template_maersk_rate, context)
            
            try:
                # 查找并删除记录
                rate = await sync_to_async(MaerskPriceRate.objects.get)(id=rate_id)
                await sync_to_async(rate.delete)()
            except Exception as e:
                maersk_rates = await sync_to_async(list)(MaerskPriceRate.objects.all())
                customers = await sync_to_async(list)(Customer.objects.all())
                context = {
                    "maersk_rates": maersk_rates,
                    "customers": customers,
                    "error": f"删除失败：{str(e)}"
                }
                return await sync_to_async(render)(request, self.template_maersk_rate, context)
            
            # 重新获取所有记录并返回
            maersk_rates = await sync_to_async(list)(MaerskPriceRate.objects.all())
            customers = await sync_to_async(list)(Customer.objects.all())
            context = {
                "maersk_rates": maersk_rates,
                "customers": customers,
                "success": "删除成功"
            }
            return await sync_to_async(render)(request, self.template_maersk_rate, context)
        elif step == "shipment_binding_log_query":
            template, context = await self.handle_shipment_binding_log_query(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "selection":
            template, context = await self.handle_order_quantity_get(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "historical_selection":
            template, context = await self.handle_order_historical_get(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "profit_selection":
            template, context = await self.handle_order_profit_get(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "delivery_st_selection":
            template, context = await self.handle_delivery_st_selection(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "caculate_all_expense":
            template, context = await self.handle_caculate_all_expense(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "cbm_analysis_selection":
            template, context = await self.handle_analysis_cbm(request)
            return await sync_to_async(render)(request, template, context)
        elif step == "delivery_timeliness_selection":
            template, context = await self.handle_delivery_timeliness_analysis(request)
            return await sync_to_async(render)(request, template, context)
        else:
            raise ValueError('ERROR STEP')

    async def _get_orders(self, request) -> list:
        start_date = request.POST.get("start_date")
        end_date = request.POST.get("end_date")
        today = datetime.today()
        six_months_ago_first_day = (today + relativedelta(months=-6)).replace(day=1)
        last_month_last_day = today + relativedelta(months=-1, day=31)

        start_date = (
            six_months_ago_first_day.strftime("%Y-%m-%d")
            if not start_date
            else start_date
        )
        end_date = (
            last_month_last_day.strftime("%Y-%m-%d") if not end_date else end_date
        )

        customers = await sync_to_async(
            lambda: {"----": None, **{c.zem_name: c.id for c in Customer.objects.all()}}
        )()
        customer_idlist = request.POST.getlist("customer")
        warehouse_list = request.POST.getlist("warehouse")

        date_type = request.POST.get("date_type")

        if date_type == "eta":
            criteria = Q(
                Q(vessel_id__vessel_eta__gte=start_date),
                Q(vessel_id__vessel_eta__lte=end_date),
                ~Q(order_type="直送"),
            )
        else:
            criteria = Q(
                Q(vessel_id__vessel_etd__gte=start_date),
                Q(vessel_id__vessel_etd__lte=end_date),
                ~Q(order_type="直送"),
            )
        if warehouse_list:
            criteria &= Q(retrieval_id__retrieval_destination_area__in=warehouse_list)
        if customer_idlist:
            customer_list = await sync_to_async(list)(
                Customer.objects.filter(id__in=customer_idlist).values("zem_name")
            )
            customer_idlist = [item["zem_name"] for item in customer_list]
            criteria &= Q(customer_name__zem_name__in=customer_idlist)
        # 展示财务确认的账单
        criteria &= Q(receivable_status__stage="confirmed")
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "customer_name",
                "warehouse",
                "retrieval_id",
                "payable_status",
                "container_number",
            )
            .filter(criteria)
            .annotate(count=Count("id"))
        )
        return orders
    
    async def handle_caculate_all_expense(self, request) -> tuple[str, dict[str, Any]]:
        fleet_pallets = await sync_to_async(list)(
            FleetShipmentPallet.objects.select_related('container_number')
            .filter(expense__isnull=False,is_recorded=False)
            .exclude(PO_ID__isnull=True)
            .exclude(PO_ID='')
        )
        expense_groups = {}
        fleet_record_mapping = {}
        for fp in fleet_pallets:
            if not fp.container_number or not fp.container_number.container_number:
                continue
                
            key = (fp.PO_ID, fp.container_number.container_number)
            if key not in expense_groups:
                expense_groups[key] = {
                    'po_id': fp.PO_ID,
                    'container_number': fp.container_number.container_number,
                    'total_expense': 0,
                    'fleet_record_ids': []
                }
                fleet_record_mapping[key] = []
            
            expense_groups[key]['total_expense'] += fp.expense or 0
            expense_groups[key]['fleet_record_ids'].append(fp.id)
            fleet_record_mapping[key].append(fp.id)

        for key, group_data in expense_groups.items():
            po_id, container_number = key
            total_expense = group_data['total_expense']
            fleet_record_ids = group_data['fleet_record_ids']
            
            if total_expense == 0 and fleet_record_ids:
                #客户自提这种，成本为0的，不用后续处理
                await sync_to_async(FleetShipmentPallet.objects.filter(
                    id__in=fleet_record_ids
                ).update)(
                    is_recorded=True  # 标记为已记录
                )  
            # 查找对应的Pallet记录
            pallets = await sync_to_async(list)(
                Pallet.objects.select_related('container_number')
                .filter(
                    PO_ID=po_id,
                    container_number__container_number=container_number
                ).distinct('PO_ID','container_number__container_number')
            )        

            if not pallets:
                continue
            
            # 通过Pallet找到对应的Order和Invoice
            for pallet in pallets:
                if not pallet.container_number:
                    continue
                
                # 查找Order
                order = await sync_to_async(Order.objects.select_related('invoice_id').get)(container_number=pallet.container_number)
                
                invoice = order.invoice_id
                if not invoice:
                    continue
                old_amount = invoice.payable_delivery_amount or 0
                new_amount = old_amount + total_expense
                # 异步更新Invoice
                await sync_to_async(Invoice.objects.filter(
                    id=invoice.id
                ).update)(
                    payable_delivery_amount=new_amount
                )     
                if fleet_record_ids:
                    await sync_to_async(FleetShipmentPallet.objects.filter(
                        id__in=fleet_record_ids
                    ).update)(
                        is_recorded=True  # 标记为已记录
                    )    
        return await self.handle_delivery_st_selection(request)          

    async def handle_delivery_st_selection(self, request) -> tuple[str, dict[str, Any]]:
        container_number = request.POST.get("container_number")
        start_date = request.POST.get("start_date")
        end_date = request.POST.get("end_date")
        today = datetime.today()
        six_months_ago_first_day = today - timedelta(days=7)
        last_month_last_day = today + timedelta(days=7)

        start_date = (
            six_months_ago_first_day.strftime("%Y-%m-%d")
            if not start_date
            else start_date
        )
        end_date = (
            last_month_last_day.strftime("%Y-%m-%d") if not end_date else end_date
        )

        customers = await sync_to_async(
            lambda: {"----": None, **{c.zem_name: c.id for c in Customer.objects.all()}}
        )()
        customer_idlist = request.POST.getlist("customer")
        warehouse_list = request.POST.getlist("warehouse")

        date_type = request.POST.get("date_type")
        if container_number:
            criteria = Q(container_number__container_number=container_number)
        else:
            if date_type == "eta":
                criteria = Q(
                    Q(vessel_id__vessel_eta__gte=start_date),
                    Q(vessel_id__vessel_eta__lte=end_date),
                    ~Q(order_type="直送"),
                )
            else:
                criteria = Q(
                    Q(vessel_id__vessel_etd__gte=start_date),
                    Q(vessel_id__vessel_etd__lte=end_date),
                    ~Q(order_type="直送"),
                )
            if warehouse_list:
                criteria &= Q(retrieval_id__retrieval_destination_area__in=warehouse_list)
            if customer_idlist:
                customer_list = await sync_to_async(list)(
                    Customer.objects.filter(id__in=customer_idlist).values("zem_name")
                )
                customer_idlist = [item["zem_name"] for item in customer_list]
                criteria &= Q(customer_name__zem_name__in=customer_idlist)
            # 展示财务确认的账单
            #criteria &= Q(receivable_status__stage="confirmed")
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "customer_name",
                "warehouse",
                "retrieval_id",
                "payable_status",
                "container_number",
                "vessel_id",
                "invoice_id",
            )
            .filter(criteria)
            .exclude(invoice_id__isnull=True)
            .annotate(count=Count("id"))
        )
        container_numbers = [order.container_number.container_number for order in orders]
        pallets = await sync_to_async(list)(
            Pallet.objects.select_related('container_number')
            .filter(container_number__container_number__in=container_numbers)
            .exclude(PO_ID__isnull=True)
            .exclude(PO_ID='')
        )
        fleet_pallets = await sync_to_async(list)(
            FleetShipmentPallet.objects.select_related('container_number')
            .filter(container_number__container_number__in=container_numbers)
            .exclude(PO_ID__isnull=True)
            .exclude(PO_ID='')
        )
        results = []
        all_destinations = set()
        for order in orders:
            container_number = order.container_number.container_number
            container_pallets = [p for p in pallets if p.container_number.container_number == container_number]
            record_expense = order.invoice_id.payable_delivery_amount

            # 按 PO 分组
            po_groups = {}
            for pallet in container_pallets:
                if pallet.PO_ID:
                    if pallet.PO_ID not in po_groups:
                        po_groups[pallet.PO_ID] = {
                            "destination": pallet.destination,
                            "delivery_type": pallet.delivery_type,
                            "pallets": [],
                        }
                    po_groups[pallet.PO_ID]["pallets"].append(pallet)

            total_expense = 0
            missing_public = []
            missing_private = []
            has_exp_des = []

            for po_id, po_data in po_groups.items():
                destination = po_data["destination"] or "未知目的地"
                delivery_type = po_data["delivery_type"] or "未知类型"

                # 查找费用
                expense_records = [
                    fp for fp in fleet_pallets
                    if fp.container_number.container_number == container_number
                    and fp.PO_ID == po_id
                ]
                po_expense = sum(fp.expense or 0 for fp in expense_records)

                if po_expense > 0:
                    total_expense += po_expense
                    has_exp_des.append(destination)
                else:
                    # 没有费用 → 分类记录
                    if delivery_type == "public":
                        missing_public.append(destination)
                    else:
                        missing_private.append(destination)
            
            order_data = {
                "container_number": container_number,
                "customer_name": order.customer_name.zem_name,
                "warehouse": order.warehouse,
                "eta": order.vessel_id.vessel_eta if order.vessel_id else None,
                "total_pallets": len(container_pallets),
                "total_expense": total_expense,
                "record_expense": record_expense,
                "has_exp_des": ", ".join(set(has_exp_des)),
                "missing_public": ", ".join(set(missing_public)),
                "missing_private": ", ".join(set(missing_private)),
            }
            
            results.append(order_data)
        context = {
            'results': results,
            'all_destinations': all_destinations,
            'start_date': start_date,
            'end_date': end_date,
            'date_type': date_type,
            'warehouse_list': request.POST.getlist("warehouse"),
            'customer_list': request.POST.getlist("customer"),
            'customers': customers,
            'area_options': self.area_options,
        }
        
        return self.template_delivery_cost_status, context

    async def handle_order_historical_get(
        self, request: HttpRequest
    ) -> tuple[str, dict[str, Any]]:
        # 支持POST和GET请求
        table_name = (request.POST.get("model") or request.GET.get("model", "")).strip()
        search_field = (request.POST.get("search_field") or request.GET.get("search_field", "")).strip()
        search_value = (request.POST.get("search_value") or request.GET.get("search_value", "")).strip()

        model_info = MODEL_CHOICES.get(table_name)
        original_model_name = model_info["model"]
        original_model = apps.get_model("warehouse", original_model_name)
        search_process = model_info["search_process"]
        has_foreignKey = model_info["has_foreignKey"]
        # 处理外键查询，就是不能直接通过界面的查询字段查到结果
        transfer_table = model_info["transfer_table"]
        
        # 特殊处理：shipment_batch_number 使用包含匹配，如果查到多条，返回简单列表
        simple_results = None
        if table_name == "shipment" and search_field == "shipment_batch_number":
            # 先在原始 Shipment 表中查找
            from warehouse.models.shipment import Shipment
            shipment_queryset = await sync_to_async(list)(
                Shipment.objects.filter(
                    shipment_batch_number__icontains=search_value
                ).values("id", "shipment_batch_number")
            )
            if len(shipment_queryset) > 0:
                # 返回简单列表，不用查询历史记录
                simple_results = shipment_queryset
                context = {
                    "model_choices": MODEL_CHOICES,
                    "table_name": table_name,
                    "search_field": search_field,
                    "search_value": search_value,
                    "records": [],
                    "simple_results": simple_results,
                    "show_simple_results": True,
                    "queried_model": Shipment.__name__,
                }
                return self.template_historical, context
        
        if transfer_table:  # 旧版账单明细需要通过总账单表中转
            filter_kwargs = {search_process: search_value}
            transfer_model = apps.get_model("warehouse", transfer_table)
            transfer_table = await sync_to_async(transfer_model.objects.get)(
                **filter_kwargs
            )

            history_records = (
                original_model.objects.filter(invoice_number__id=transfer_table.id)
                .select_related("history_user")
                .order_by("-history_date")
            )
        else:
            if search_field == "container_number":
                filter_kwargs = {search_process: search_value}
                if has_foreignKey:  # 有container_number外键，可以直接查找
                    history_records = (
                        original_model.objects.filter(**filter_kwargs)
                        .select_related("history_user")
                        .order_by("-history_date")
                    )
                else:  # 没有外键，先找到原始表，再找历史表
                    origin_table = await sync_to_async(original_model.objects.get)(
                        **filter_kwargs
                    )
                    historical_table = "Historical" + original_model_name
                    original_model = apps.get_model("warehouse", historical_table)
                    history_records = (
                        original_model.objects.filter(id=origin_table.id)
                        .select_related("history_user")
                        .order_by("-history_date")
                    )
            else:
                if search_field == "invoice_number":
                    # 检查模型是否有 invoice_number 外键
                    try:
                        field = original_model._meta.get_field("invoice_number")
                        if hasattr(field, 'remote_field') and field.remote_field:
                            filter_kwargs = {"invoice_number__invoice_number": search_value}
                        else:
                            filter_kwargs = {"invoice_number": search_value}
                    except Exception:
                        filter_kwargs = {"invoice_number": search_value}
                else:
                    filter_kwargs = {search_field: search_value}
                history_records = (
                    original_model.objects.filter(**filter_kwargs)
                    .select_related("history_user")
                    .order_by("-history_date")
                )

        if model_info.get("filters"):
            history_records = history_records.filter(**model_info["filters"])

        # 转换为同步查询
        history_records = await sync_to_async(list)(history_records)

        # 准备显示数据
        records_data = []
        user_ids = {r.history_user_id for r in history_records if r.history_user_id}

        users = await sync_to_async(
            lambda: User.objects.filter(id__in=user_ids).in_bulk()
        )()

        for record in history_records:
            # 基础信息
            record_data = {
                "date": record.history_date,
                "user": users.get(record.history_user_id),
                "display_type": (
                    "创建"
                    if record.history_type == "+"
                    else "删除" if record.history_type == "-" else "修改"
                ),
                "type": record.history_type,  # 保留原始类型标识
                "record": record,  # 保留原始记录对象
            }

            # 异步获取所有字段值
            get_fields = sync_to_async(
                lambda r: {
                    f.name: (
                        getattr(r, f.name, None)  # 安全获取属性，不存在时返回None
                        if not f.is_relation  # 如果不是关系字段
                        else (
                            (
                                getattr(r, f.name + "_id", None)  # 先尝试获取外键ID
                                if getattr(r, f.name + "_id", None)
                                is not None  # 如果有外键ID
                                else None  # 没有外键ID则返回None
                            )
                            if f.many_to_one or f.one_to_one  # 只处理多对一和一对一关系
                            else [obj.pk for obj in getattr(r, f.name).all()]
                        )  # 处理多对多关系
                    )
                    for f in r.__class__._meta.get_fields()
                    if f.name
                    not in [
                        "history_id",
                        "history_date",
                        "history_user",
                        "history_type",
                        "history_change_reason",
                    ]
                },
                thread_sensitive=True,
            )
            all_fields = await get_fields(record)

            # 获取字段中文映射
            def get_field_display_name(field_name):
                # 从model_info的mapping中查找中文名
                display_name = next(
                    (
                        k
                        for k, v in model_info.get("mapping", {}).items()
                        if v == field_name
                    ),
                    field_name,
                )
                return (
                    display_name[0] if isinstance(display_name, tuple) else display_name
                )

            # 处理所有字段的中文显示
            display_fields = {}
            for field_name, value in all_fields.items():

                field_cn = get_field_display_name(field_name)

                # 处理布尔值
                if isinstance(value, bool):
                    display_value = self.get_bool_display(field_cn, None, value)
                else:
                    display_value = await self.safe_get_attr(record, field_name)
                    # display_value = str(value) if value is not None else '空'

                display_fields[field_cn] = display_value

            # 处理固定字段(station_fields)的中文名
            station_fields = [
                get_field_display_name(f) for f in model_info.get("station_field", [])
            ]

            # 添加到记录数据
            record_data.update(
                {"station_fields": station_fields, "all_fields": display_fields}
            )

            if record.history_type == "+":
                creation_fields = {}
                creation_empty_fields = []
                creation_default_fields = {}
                for field_name, value in all_fields.items():
                    field_cn = get_field_display_name(field_name)
                    if (
                        value is None
                        or isinstance(value, str) and not value.strip()
                        or isinstance(value, (list, tuple, set, dict)) and not value
                    ):
                        creation_empty_fields.append(field_cn)
                        continue

                    # 创建记录没有旧值，仅将仍等于静态模型默认值的字段单独汇总。
                    # 未配置默认值的 0、False 仍作为有效值展示。
                    model_field = record._meta.get_field(field_name)
                    if (
                        model_field.has_default()
                        and not callable(model_field.default)
                        and not self.is_value_changed(model_field.default, value)
                    ):
                        creation_default_fields[field_cn] = display_fields[field_cn]
                    else:
                        creation_fields[field_cn] = display_fields[field_cn]
                record_data.update({
                    "creation_fields": creation_fields,
                    "creation_empty_fields": creation_empty_fields,
                    "creation_default_fields": creation_default_fields,
                })

            if record.history_type == "~":  # 修改记录需要特殊处理
                changes = []

                # 获取上一条记录
                get_prev_record = sync_to_async(
                    lambda r: original_model.objects.filter(
                        id=r.id, history_date__lt=r.history_date
                    )
                    .order_by("-history_date")
                    .first(),
                    thread_sensitive=True,
                )
                prev_record = await get_prev_record(record)

                if prev_record:
                    prev_fields = await get_fields(prev_record)

                    for field_name, current_value in all_fields.items():
                        if field_name in prev_fields:
                            previous_value = prev_fields[field_name]
                            if self.is_value_changed(previous_value, current_value):
                                field_cn = get_field_display_name(field_name)

                                # 处理显示文本
                                if isinstance(current_value, bool) or isinstance(
                                    previous_value, bool
                                ):
                                    display_text = self.get_bool_display(
                                        field_cn, previous_value, current_value
                                    )
                                else:
                                    old_val = (
                                        str(previous_value)
                                        if previous_value is not None
                                        else "空"
                                    )
                                    new_val = (
                                        str(current_value)
                                        if current_value is not None
                                        else "空"
                                    )
                                    display_text = f"{old_val} → {new_val}"

                                changes.append(
                                    {
                                        "field": field_cn,
                                        "change_text": display_text,
                                        "raw_field": field_name,
                                        "old_value": previous_value,
                                        "new_value": current_value,
                                        "is_changed": self.is_value_changed(
                                            previous_value, current_value
                                        ),  # 标记实际变化的字段
                                    }
                                )

                # 添加必要字段(未变化的)
                for field in model_info.get("station_field", []):
                    if field in all_fields and field not in [
                        change["raw_field"] for change in changes
                    ]:
                        field_cn = get_field_display_name(field)
                        value = all_fields.get(field_cn, "空")

                        changes.append(
                            {
                                "field": field_cn,
                                "change_text": value,
                                "raw_field": field,
                                "old_value": value,
                                "new_value": value,
                                "is_changed": False,  # 标记为未变化
                            }
                        )

                record_data["changes"] = changes

            records_data.append(record_data)
        context = {
            "model_choices": MODEL_CHOICES,
            "table_name": table_name,
            "search_field": search_field,
            "search_value": search_value,
            "records": records_data,
            "queried_model": original_model.__name__,
        }
        return self.template_historical, context

    async def safe_get_attr(self, obj, attr_name):
        # 同步处理函数
        def _sync_get_attr(obj, attr_name):
            try:
                # 特殊处理：appointment_id和master_shipment_batch_number显示对应的批次号
                if attr_name in ["appointment_id", "master_shipment_batch_number"]:
                    value = getattr(obj, attr_name, None)
                    if value:
                        try:
                            # 查找对应的shipment记录
                            from warehouse.models.shipment import Shipment
                            shipment = Shipment.objects.filter(pk=value).first()
                            if shipment and shipment.shipment_batch_number:
                                return shipment.shipment_batch_number
                        except Exception:
                            pass
                    return str(value) if value else "空"

                # 先尝试直接获取外键ID而不触发查询
                field_id = getattr(obj, f"{attr_name}_id", None)

                # 如果外键ID存在，再尝试获取对象
                if field_id is not None:
                    try:
                        value = getattr(obj, attr_name)
                        if isinstance(value, Model):
                            return str(value)
                    except ObjectDoesNotExist:
                        return f"关联对象(ID:{field_id})不存在"

                # 处理普通字段或空值
                value = getattr(obj, attr_name, None)
                if value is None:
                    return "空"

                # 处理ManyToMany等关系
                if hasattr(value, "all"):
                    return ", ".join(str(item) for item in value.all()[:5])

                return str(value)

            except Exception as e:
                return f"错误: {str(e)}"

        return await sync_to_async(_sync_get_attr, thread_sensitive=True)(
            obj, attr_name
        )

    # 智能判断值是否真正发生变化
    def is_value_changed(self, old_val, new_val):
        if old_val is None and new_val is None:
            return False
        if old_val is None or new_val is None:
            return True

        # 比较日期有没有改变
        if hasattr(old_val, "isoformat") and hasattr(new_val, "isoformat"):
            return old_val.isoformat() != new_val.isoformat()

        old_str = str(old_val.pk) if hasattr(old_val, "pk") else str(old_val)
        new_str = str(new_val.pk) if hasattr(new_val, "pk") else str(new_val)
        if str(old_str).strip() == str(new_str).strip():
            return False

        return old_val != new_val

    # 统一处理布尔类型字段的界面显示
    def get_bool_display(self, field_name_cn, old_value, new_value):
        if old_value is None and new_value is True:
            return f"确认{field_name_cn}"
        elif old_value is None and new_value is False:
            return f"取消{field_name_cn}"
        elif old_value == new_value:
            return f"{'已' if new_value else '未'}{field_name_cn}"
        elif old_value is True and new_value is False:
            return f"取消{field_name_cn}"
        elif old_value is False and new_value is True:
            return f"确认{field_name_cn}"
        else:
            return f"{'已' if new_value else '未'}{field_name_cn}"

    async def _get_cbm_analysis_criteria(self, start_date, end_date, customer_idlist, warehouse_list, date_type, order_type):
        
        customers = await sync_to_async(
            lambda: {"----": None, **{c.zem_name: c.id for c in Customer.objects.all()}}
        )()      

        if date_type == "eta":
            criteria = Q(
                Q(vessel_id__vessel_eta__gte=start_date),
                Q(vessel_id__vessel_eta__lte=end_date),
            )
        elif date_type == "etd":
            criteria = Q(
                Q(vessel_id__vessel_etd__gte=start_date),
                Q(vessel_id__vessel_etd__lte=end_date),
            )
        else:
            criteria = Q(
                Q(retrieval_id__actual_retrieval_timestamp__gte=start_date),
                Q(retrieval_id__actual_retrieval_timestamp__lte=end_date),
            )
        if order_type == "直送":
            criteria &= Q(order_type="直送")
        else:
            criteria &= ~Q(order_type="直送")
        if warehouse_list:
            criteria &= Q(retrieval_id__retrieval_destination_area__in=warehouse_list)
        if customer_idlist:
            customer_list = await sync_to_async(list)(
                Customer.objects.filter(id__in=customer_idlist).values("zem_name")
            )
            customer_idlist = [item["zem_name"] for item in customer_list]
            criteria &= Q(customer_name__zem_name__in=customer_idlist)
        return criteria
    async def handle_delivery_timeliness_analysis(
        self, request: HttpRequest
    ) -> tuple[str, dict[str, Any]]:
        '''仓点的时效统计'''
        warehouse = request.POST.get("warehouse")
        region = request.POST.get("region")
        start_date = request.POST.get("start_date")
        end_date = request.POST.get("end_date")
        date_type = request.POST.get("date_type", "etd")  # 默认为ETD
        show_container = request.POST.get("show_batch", "false") == "true"  # 展示柜号
        
        # 设置默认时间范围：过去一个月到今天
        today = datetime.today()
        one_month_ago = today - timedelta(days=30)
        
        if not start_date:
            start_date = one_month_ago.strftime("%Y-%m-%d")
        if not end_date:
            end_date = today.strftime("%Y-%m-%d")
        # 查询符合条件的Pallet记录，按container_number和destination归类
        # 首先获取所有相关的Order记录，根据date_type筛选
        if date_type == "eta":
            order_criteria = Q(
                vessel_id__vessel_eta__gte=start_date,
                vessel_id__vessel_eta__lte=end_date
            )
        elif date_type == "etd":  # etd
            order_criteria = Q(
                vessel_id__vessel_etd__gte=start_date,
                vessel_id__vessel_etd__lte=end_date
            )
        else:
            
            order_criteria = Q(
                offload_id__offload_at__gte=start_date,
                offload_id__offload_at__lte=end_date
            )
        
        # 添加warehouse筛选条件
        if warehouse:
            order_criteria &= Q(warehouse__name__contains=warehouse)
        
        # 获取符合条件的Order记录
        orders = await sync_to_async(list)(
            Order.objects.filter(order_criteria).select_related("container_number", "vessel_id", "offload_id")
        )
        
        # 获取这些Order关联的Container编号
        container_numbers = [order.container_number.container_number for order in orders if order.container_number]
        
        # 获取与这些Container相关的Pallet记录，且绑定的shipment的shipped_at不为空
        # 构建基础查询条件
        base_filter = Q(
            container_number__container_number__in=container_numbers,
            shipment_batch_number__shipped_at__isnull=False  # 绑定的shipment的shipped_at不为空
        )
        
        # 区域到仓点的映射
        region_warehouse_mapping = {
            # LA仓库区域
            "美西一区": ["ONT8", "ONT9", "LAX9", "LGB8", "SBD1", "POC1", "POC2", "POC3", "IUSI", "IUSP", "IUSQ", "IUTI", "IUSW", "LGB4", "LGB6", "SBD2", "SNAA4", "XLX7", "PSP3"],
            "美西二区": ["LAS1", "VT2", "MIT2", "IUTE", "HLI2", "SMF3", "SCK4", "GYR2", "GYR3", "GEU2", "GEU3", "GEU5", "TCY1", "TCY2", "SCK8", "QXY5", "QXY8", "LAS6", "PHX5", "PHX7", "SMF6", "SCK1", "OAK3", "MCE1", "FAT2", "MCC1"],
            "美西三区 (HT)": ["ABQ2", "SLC2", "FTW1", "FTW5", "HOU8", "IAH3", "SAT4", "AMA1", "OKC2"],
            "美西四区 (MO)": ["PSC2", "GEG2", "PDX7", "FOE1", "LIT2", "DEN", "IND9", "MQJ1", "FWA4", "ORD2", "RFD2", "STL3", "MEM1"],
            "美西七区": ["整柜 UPS/FedEx"],
            # NJ仓库区域
            "美东一区(1)": ["TEB6", "TEB9", "ACY2"],
            "美东一区(2)": ["TEB3", "TEB4", "XEW5", "ABE5", "ABE4"],
            "美东二区": ["SWF1", "SWF2", "AVP1", "MDT4", "BDT1"],
            "美东三区": ["DCA6", "HIA1", "HGR2", "RMN3", "IST"],
            "美东四区": ["BOS7", "ORF2", "CHO1", "XLX1", "PIT2", "RDJ2"],
            "美东五区": ["DET1", "DET2", "XLX6", "CLT6", "CMH2", "CMH3"],
            # SAV仓库区域
            "萨瓦纳一区": ["MGE3", "JAX3", "CLT3", "XLX6", "RYY2"],
            "萨瓦纳二区": ["RDU2", "RDU4", "GSO1", "IUSR"],
            "萨瓦纳三区": ["TPA2", "TPA3", "PB13", "MCO2", "XPO2"],
            "萨瓦纳四区": ["HSV1", "HSV2", "BNA3", "NA6"],
            "萨瓦纳五区": ["MEM1", "MEM8", "CHA2", "TMB8"]
        }
        
        # 处理"不分区"的情况
        destinations = []
        if region != "不分区":
            # 获取该区域的所有仓点
            destinations = region_warehouse_mapping.get(region, [])
            # 处理仓点值，对于包含-的，只保留-后面的部分
            processed_destinations = []
            for destination in destinations:
                if '-' in destination:
                    # 以-分组，只保留后面的部分
                    processed_destination = destination.split('-')[-1]
                    processed_destinations.append(processed_destination)
                else:
                    processed_destinations.append(destination)
            destinations = processed_destinations
        
        # 如果不是"不分区"，添加destination筛选条件
        if region != "不分区":
            # 构建destination的筛选条件，处理包含-的情况
            destination_filter = Q()
            for destination in destinations:
                # 匹配精确相等的情况
                destination_filter |= Q(destination=destination)
                # 匹配destination包含-的情况，如"destination-xxx"
                destination_filter |= Q(destination__startswith=f"{destination}-")
            base_filter &= destination_filter
        
        pallets = await sync_to_async(list)(
            Pallet.objects.filter(
                base_filter
            ).select_related("container_number", "shipment_batch_number")
        )

        # 按container_number和destination分组
        container_destination_groups = {}
        for pallet in pallets:
            if not pallet.container_number or not pallet.destination:
                continue
            
            # 处理destination值，去掉-后用于分组
            processed_destination = pallet.destination
            if '-' in processed_destination:
                # 以-分组，只保留后面的部分
                processed_destination = processed_destination.split('-')[-1]
            
            key = (pallet.container_number.container_number, processed_destination)
            if key not in container_destination_groups:
                container_destination_groups[key] = {
                    "container_number": pallet.container_number.container_number,
                    "destination": processed_destination,
                    "pallets": [],
                    "shipments": set()
                }
            container_destination_groups[key]["pallets"].append(pallet)
            if pallet.shipment_batch_number:
                container_destination_groups[key]["shipments"].add(pallet.shipment_batch_number)
        
        # 处理数据，计算时效
        container_results = []
        destination_stats = {}
        
        # 初始化所有目的地的统计信息
        for destination in destinations:
            destination_stats[destination] = {
                "appointment_days": [],
                "shipped_days": [],
                "arrived_days": []
            }
        
        for key, group in container_destination_groups.items():
            container_number, destination = key
            
            # 确保destination_stats中存在该目的地的统计信息
            if destination not in destination_stats:
                destination_stats[destination] = {
                    "appointment_days": [],
                    "shipped_days": [],
                    "arrived_days": []
                }
            
            # 处理每个shipment
            for shipment in group["shipments"]:
                # 获取关联的Order，用于获取offload_at
                order = next((o for o in orders if o.container_number and o.container_number.container_number == container_number), None)
                
                # 即使没有offload_id，也处理统计信息
                if order and order.offload_id and order.offload_id.offload_at:
                    offload_at = order.offload_id.offload_at
                    
                    # 计算预约时效：shipment_appointment - offload_at
                    appointment_days = None
                    if shipment.shipment_appointment:
                        appointment_delta = shipment.shipment_appointment - offload_at
                        appointment_days = appointment_delta.days
                        destination_stats[destination]["appointment_days"].append(appointment_days)
                    
                    # 计算出库时效：shipped_at - offload_at
                    shipped_days = None
                    if shipment.shipped_at:
                        shipped_delta = shipment.shipped_at - offload_at
                        shipped_days = shipped_delta.days
                        destination_stats[destination]["shipped_days"].append(shipped_days)
                    
                    # 计算送达时效：arrived_at - offload_at
                    arrived_days = None
                    if shipment.arrived_at:
                        arrived_delta = shipment.arrived_at - offload_at
                        arrived_days = arrived_delta.days
                        destination_stats[destination]["arrived_days"].append(arrived_days)
                    
                    # 格式化日期，只显示月日
                    offload_date = offload_at.strftime("%m-%d") if offload_at else ""
                    appointment_date = shipment.shipment_appointment.strftime("%m-%d") if shipment.shipment_appointment else ""
                    shipped_date = shipment.shipped_at.strftime("%m-%d") if shipment.shipped_at else ""
                    arrived_date = shipment.arrived_at.strftime("%m-%d") if shipment.arrived_at else ""
                    
                    # 查找destination对应的区域
                    region_name = ""
                    if region == "不分区":
                        for region_key, destinations_list in region_warehouse_mapping.items():
                            # 检查destination是否在该区域的仓点列表中
                            if destination in destinations_list:
                                region_name = region_key
                                break
                            # 检查处理后的destination是否在该区域的仓点列表中
                            for dest in destinations_list:
                                if '-' in dest and destination == dest.split('-')[-1]:
                                    region_name = region_key
                                    break
                            if region_name:
                                break
                    
                    container_results.append({
                        "container_number": container_number,
                        "destination": destination,
                        "region": region_name,
                        "offload_date": offload_date,
                        "appointment_date": appointment_date,
                        "shipped_date": shipped_date,
                        "arrived_date": arrived_date,
                        "appointment_days": appointment_days,
                        "shipped_days": shipped_days,
                        "arrived_days": arrived_days
                    })
                else:
                    # 没有offload_id时，至少记录shipped_days
                    if shipment.shipped_at:
                        # 确保destination_stats中存在该目的地的统计信息
                        if destination not in destination_stats:
                            destination_stats[destination] = {
                                "appointment_days": [],
                                "shipped_days": [],
                                "arrived_days": []
                            }
                        # 使用shipment_appointment作为参考时间
                        if shipment.shipment_appointment:
                            shipped_delta = shipment.shipped_at - shipment.shipment_appointment
                            shipped_days = shipped_delta.days
                            destination_stats[destination]["shipped_days"].append(shipped_days)
                        
                        if shipment.arrived_at and shipment.shipment_appointment:
                            arrived_delta = shipment.arrived_at - shipment.shipment_appointment
                            arrived_days = arrived_delta.days
                            destination_stats[destination]["arrived_days"].append(arrived_days)
        
        # 计算每个目的地的平均时效
        for dest, stats in destination_stats.items():
            avg_appointment = sum(stats["appointment_days"]) / len(stats["appointment_days"]) if stats["appointment_days"] else 0
            avg_shipped = sum(stats["shipped_days"]) / len(stats["shipped_days"]) if stats["shipped_days"] else 0
            avg_arrived = sum(stats["arrived_days"]) / len(stats["arrived_days"]) if stats["arrived_days"] else 0
            destination_stats[dest]["avg_appointment"] = avg_appointment
            destination_stats[dest]["avg_shipped"] = avg_shipped
            destination_stats[dest]["avg_arrived"] = avg_arrived
        
        # 为每个容器结果添加平均时效信息
        for result in container_results:
            dest = result["destination"]
            if dest in destination_stats:
                result["avg_appointment"] = destination_stats[dest]["avg_appointment"]
                result["avg_shipped"] = destination_stats[dest]["avg_shipped"]
                result["avg_arrived"] = destination_stats[dest]["avg_arrived"]
            else:
                result["avg_appointment"] = 0
                result["avg_shipped"] = 0
                result["avg_arrived"] = 0
        
        # 按目的地和柜号排序
        container_results.sort(key=lambda x: (x["destination"], x["container_number"]))
        
        # 计算每个目的地的柜数
        destination_counts = {}
        for result in container_results:
            dest = result["destination"]
            if dest not in destination_counts:
                destination_counts[dest] = 0
            destination_counts[dest] += 1
        
        if show_container:
            # 展示柜号模式
            context = {
                "container_results": container_results,
                "destination_counts": destination_counts,
                "warehouse": warehouse,
                "region": region,
                "start_date": start_date,
                "end_date": end_date,
                "date_type": date_type,
                "show_batch": show_container
            }
        else:
            # 不展示柜号模式，按目的地汇总
            results = []
            for destination, stats in destination_stats.items():
                results.append({
                    "destination": destination,
                    "appointment_days": stats["appointment_days"],
                    "shipped_days": stats["shipped_days"],
                    "arrived_days": stats["arrived_days"],
                    "avg_appointment_days": stats["avg_appointment"],
                    "avg_shipped_days": stats["avg_shipped"],
                    "avg_arrived_days": stats["avg_arrived"]
                })
            
            context = {
                "results": results,
                "warehouse": warehouse,
                "region": region,
                "start_date": start_date,
                "end_date": end_date,
                "date_type": date_type,
                "show_batch": show_container
            }
        
        return self.template_timeliness_statistics, context

    async def handle_analysis_cbm(
        self, request: HttpRequest
    ) -> tuple[str, dict[str, Any]]:
        start_date = request.POST.get("start_date")
        end_date = request.POST.get("end_date")
        customer_idlist = request.POST.getlist("customer")
        warehouse_list = request.POST.getlist("warehouse")
        date_type = request.POST.get("date_type")
        display_type = request.POST.get("display_type", "destination")  # 默认按仓点展示
        today = datetime.today()
        six_months_ago_first_day = (today + relativedelta(months=-6)).replace(day=1)
        last_month_last_day = today + relativedelta(months=-1, day=31)
        start_date = (
            six_months_ago_first_day.strftime("%Y-%m-%d")
            if not start_date
            else start_date
        )
        end_date = (
            last_month_last_day.strftime("%Y-%m-%d") if not end_date else end_date
        )
        order_type = request.POST.get("order_type")
        criteria = await self._get_cbm_analysis_criteria(start_date, end_date, customer_idlist, warehouse_list, date_type, order_type)    

        # 获取符合条件的订单
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "customer_name",
                "warehouse",
                "retrieval_id",
                "container_number",
                "vessel_id",  # 添加vessel_id的select_related
            )
            .filter(criteria)
            .annotate(count=Count("id"))
        )
        
        # 收集所有相关的容器ID
        container_ids = [order.container_number.id for order in orders if order.container_number]
        container_numbers = [order.container_number for order in orders if order.container_number]
        
        # 创建容器ID到订单的映射，用于获取客户信息
        container_to_order = {order.container_number.id: order for order in orders if order.container_number}
        
        # 查找最新的通用报价表，去读取组合柜三张表，每个区都有哪些仓点
        region_des = await sync_to_async(self._get_combina_region)(warehouse_list)
        
        # 构建区域到仓点的映射，方便快速查询
        region_to_locations = {}
        location_to_region = {}
        for region in region_des:
            region_name = region["region"]
            region_to_locations[region_name] = region["locations"]
            for location in region["locations"]:
                location_to_region[location] = region_name
        
        # 从PackingList表查询数据，包含container_number
        packing_lists = await sync_to_async(list)(
            PackingList.objects
            .filter(container_number_id__in=container_ids)  # 使用容器ID进行查询
            .values("container_number_id", "destination", "cbm", "total_weight_kg", "total_weight_lbs")
        )
        
        # 按destination和customer分组统计
        destination_stats = {}
        for pl in packing_lists:
            container_id = pl.get("container_number_id")
            if not container_id:
                continue
            
            # 获取订单信息以获取客户
            order = container_to_order.get(container_id)
            if not order:
                continue
            
            customer = order.customer_name.zem_name if order.customer_name else "未知客户"
            destination = pl.get("destination")
            if not destination:
                continue
            
            cbm = pl.get("cbm", 0) or 0
            weight = pl.get("total_weight_kg", 0) or 0
            weight_lbs = pl.get("total_weight_lbs", 0) or 0
            
            # 使用(destination, customer)作为键
            key = (destination, customer)
            if key not in destination_stats:
                destination_stats[key] = {
                    "total_cbm": 0,
                    "total_weight": 0,
                    "total_weight_lbs": 0,
                    "region": location_to_region.get(destination, "未知区"),
                    "customer": customer
                }
            
            destination_stats[key]["total_cbm"] += cbm
            destination_stats[key]["total_weight"] += weight
            destination_stats[key]["total_weight_lbs"] += weight_lbs

        # 按仓点合并统计（不区分客户）
        destination_stats_merged = {}
        for (destination, customer), stats in destination_stats.items():
            if destination not in destination_stats_merged:
                destination_stats_merged[destination] = {
                    "total_cbm": 0,
                    "total_weight": 0,
                    "total_weight_lbs": 0,
                    "region": stats["region"]
                }
            destination_stats_merged[destination]["total_cbm"] += stats["total_cbm"]
            destination_stats_merged[destination]["total_weight"] += stats["total_weight"]
            destination_stats_merged[destination]["total_weight_lbs"] += stats["total_weight_lbs"]
        
        # 转换为列表格式（按仓点）
        destination_list = []
        for destination, stats in destination_stats_merged.items():
            destination_list.append({
                "destination": destination,
                "total_cbm": round(stats["total_cbm"], 2),
                "total_weight": round(stats["total_weight"], 2),
                "total_weight_lbs": round(stats["total_weight_lbs"], 2),
                "region": stats["region"]
            })
        
        # 按区分组统计
        region_stats = {}
        for (destination, customer), stats in destination_stats.items():
            region = stats["region"]
            if region not in region_stats:
                region_stats[region] = {
                    "total_cbm": 0,
                    "total_weight": 0,
                    "total_weight_lbs": 0,
                    "destinations": []
                }
            
            region_stats[region]["total_cbm"] += stats["total_cbm"]
            region_stats[region]["total_weight"] += stats["total_weight"]
            region_stats[region]["total_weight_lbs"] += stats["total_weight_lbs"]
            region_stats[region]["destinations"].append({
                "destination": destination,
                "customer": customer,
                "total_cbm": round(stats["total_cbm"], 2),
                "total_weight": round(stats["total_weight"], 2),
                "total_weight_lbs": round(stats["total_weight_lbs"], 2)
            })
        
        # 按客户分组统计
        customer_stats = {}
        for (destination, customer), stats in destination_stats.items():
            if customer not in customer_stats:
                customer_stats[customer] = {
                    "total_cbm": 0,
                    "total_weight": 0,
                    "total_weight_lbs": 0,
                    "destinations": []
                }
            
            customer_stats[customer]["total_cbm"] += stats["total_cbm"]
            customer_stats[customer]["total_weight"] += stats["total_weight"]
            customer_stats[customer]["total_weight_lbs"] += stats["total_weight_lbs"]
            customer_stats[customer]["destinations"].append({
                "destination": destination,
                "region": stats["region"],
                "total_cbm": round(stats["total_cbm"], 2),
                "total_weight": round(stats["total_weight"], 2),
                "total_weight_lbs": round(stats["total_weight_lbs"], 2)
            })
        
        # 计算总CBM
        total_cbm_all = sum(stats["total_cbm"] for stats in region_stats.values())
        
        # 转换为列表格式（按区域）
        region_list = []
        for region, stats in region_stats.items():
            # 计算区域占比
            region_percentage = round((stats["total_cbm"] / total_cbm_all * 100), 2) if total_cbm_all > 0 else 0
            
            # 计算每个仓点占区域的比例
            for dest in stats["destinations"]:
                dest_percentage = round((dest["total_cbm"] / stats["total_cbm"] * 100), 2) if stats["total_cbm"] > 0 else 0
                dest["percentage"] = dest_percentage
            
            region_list.append({
                "region": region,
                "total_cbm": round(stats["total_cbm"], 2),
                "total_weight": round(stats["total_weight"], 2),
                "total_weight_lbs": round(stats["total_weight_lbs"], 2),
                "percentage": region_percentage,
                "destinations": stats["destinations"]
            })
        
        # 转换为列表格式（按客户）
        customer_list = []
        for customer, stats in customer_stats.items():
            # 计算客户占总CBM的比例
            customer_percentage = round((stats["total_cbm"] / total_cbm_all * 100), 2) if total_cbm_all > 0 else 0
            
            # 计算每个仓点占客户的比例
            for dest in stats["destinations"]:
                dest_percentage = round((dest["total_cbm"] / stats["total_cbm"] * 100), 2) if stats["total_cbm"] > 0 else 0
                dest["percentage"] = dest_percentage
            
            customer_list.append({
                "customer": customer,
                "total_cbm": round(stats["total_cbm"], 2),
                "total_weight": round(stats["total_weight"], 2),
                "total_weight_lbs": round(stats["total_weight_lbs"], 2),
                "percentage": customer_percentage,
                "destinations": stats["destinations"]
            })
        
        # 为按仓点展示计算占比
        for item in destination_list:
            item["percentage"] = round((item["total_cbm"] / total_cbm_all * 100), 2) if total_cbm_all > 0 else 0
        
        # 准备上下文数据
        context = {
            "start_date": start_date,
            "end_date": end_date,
            "date_type": date_type,
            "warehouse_list": warehouse_list,
            "customer_list": customer_idlist,
            "customers": await sync_to_async(lambda: {"----": None, **{c.zem_name: c.id for c in Customer.objects.all()}})(),
            "area_options": self.area_options,
            "display_type": display_type,
            "destination_list": destination_list,
            "region_list": region_list,
            "customer_list": customer_list,
            "order_type": order_type,
        }

        return self.template_cbm_analysis, context

    def _get_combina_region(
        self, warehouse_list: List
    ):
        """
        获取组合柜区域配置。
        warehouse_list: ['NJ', 'SAV', 'LA'] 或 []
        """
        now_date = timezone.now().date()
        
        # 直接执行数据库查询，因为该方法会被sync_to_async包装
        target_quote = QuotationMaster.objects.filter(
            Q(exclusive_user__isnull=True) | Q(exclusive_user=""), # Q 对象放在前面
            quote_type="receivable",                               # 普通参数跟在后面
            effective_date__lte=now_date
        ).latest('effective_date')
        
        full_mapping = {
            "NJ": "NJ_COMBINA",
            "SAV": "SAV_COMBINA",
            "LA": "LA_COMBINA",
        }

        if not warehouse_list:
            selected_prefixes = list(full_mapping.values())
        else:
            selected_prefixes = [full_mapping[w] for w in warehouse_list if w in full_mapping]

        # 3. 批量查询费用明细
        fee_details = FeeDetail.objects.filter(
            quotation_id=target_quote.id, 
            fee_type__in=selected_prefixes
        )

        # 4. 解析并重组数据
        # 最终格式：[{"region": "美东一区", "locations": ["ABE8", ...]}, ...]
        combined_result = []
        # 辅助变量，用于合并相同名字的区域
        region_map = {}

        for detail in fee_details:
            # 假设 details 字段是 JSONField，如果是字符串则需要 json.loads(detail.details)
            data = detail.details or {}
            
            for region_name, tiers in data.items():
                # 清洗区域名称（处理 LA 数据中可能存在的换行符）
                clean_region_name = region_name.replace('\n', '').strip()
                
                # 汇总该区域下所有梯度的 location
                all_locations = []
                for tier in tiers:
                    locations = tier.get("location", [])
                    # 过滤掉空字符串并去重
                    valid_locs = [str(loc).strip() for loc in locations if loc and str(loc).strip()]
                    all_locations.extend(valid_locs)

                if not all_locations:
                    continue

                if clean_region_name in region_map:
                    # 如果区域名已存在，合并仓点并去重
                    existing_locs = set(region_map[clean_region_name]["locations"])
                    existing_locs.update(all_locations)
                    region_map[clean_region_name]["locations"] = list(existing_locs)
                else:
                    region_map[clean_region_name] = {
                        "region": clean_region_name,
                        "locations": list(set(all_locations)) # 初始去重
                    }

        # 5. 转换为列表格式返回
        return list(region_map.values())
    
    async def handle_order_profit_get(
        self, request: HttpRequest
    ) -> tuple[str, dict[str, Any]]:
        '''转运订单利润统计'''
        start_date = request.POST.get("start_date")
        end_date = request.POST.get("end_date")
        today = datetime.today()
        six_months_ago_first_day = (today + relativedelta(months=-6)).replace(day=1)
        last_month_last_day = today + relativedelta(months=-1, day=31)

        start_date = (
            six_months_ago_first_day.strftime("%Y-%m-%d")
            if not start_date
            else start_date
        )
        end_date = (
            last_month_last_day.strftime("%Y-%m-%d") if not end_date else end_date
        )

        customers = await sync_to_async(
            lambda: {"----": None, **{c.zem_name: c.id for c in Customer.objects.all()}}
        )()
        customer_idlist = request.POST.getlist("customer")
        warehouse_list = request.POST.getlist("warehouse")

        date_type = request.POST.get("date_type")

        if date_type == "eta":
            criteria = Q(
                Q(vessel_id__vessel_eta__gte=start_date),
                Q(vessel_id__vessel_eta__lte=end_date),
                ~Q(order_type="直送"),
            )
        elif date_type == "etd":
            criteria = Q(
                Q(vessel_id__vessel_etd__gte=start_date),
                Q(vessel_id__vessel_etd__lte=end_date),
                ~Q(order_type="直送"),
            )
        elif date_type == "retrieval_timestamp":
            criteria = Q(
                Q(retrieval_id__target_retrieval_timestamp_lower__gte=start_date),
                Q(retrieval_id__actual_retrieval_timestamp__lte=end_date),
                ~Q(order_type="直送"),
            )
        if warehouse_list:
            criteria &= Q(retrieval_id__retrieval_destination_area__in=warehouse_list)
        if customer_idlist:
            customer_list = await sync_to_async(list)(
                Customer.objects.filter(id__in=customer_idlist).values("zem_name")
            )
            customer_idlist = [item["zem_name"] for item in customer_list]
            criteria &= Q(customer_name__zem_name__in=customer_idlist)
        # 展示财务确认的账单
        orders = await sync_to_async(list)(
            Order.objects.select_related(
                "customer_name",
                "warehouse",
                "retrieval_id",
                "payable_status",
                "container_number",
            )
            .filter(criteria)
            .annotate(count=Count("id"))
        )

        results = []
        total_income = 0
        total_expense = 0
        total_profit = 0
        profit_values = []
        total_preport_receivable = 0
        total_preport_payable = 0
        receivable_delivery = 0
        payable_delivery = 0
        total_payout_fee = 0
        for order in orders:
            container_number = order.container_number.container_number
            customer_name = order.customer_name.zem_name

            def get_confirmed_invoice(container):
                status = InvoiceStatusv2.objects.select_related(
                    "invoice", 
                    "invoice__customer", 
                    "invoice__container_number"
                ).filter(
                    container_number=container,
                    invoice_type__in=["receivable", "payable"],
                    finance_status="completed"
                ).order_by('id').first() # 同步环境下用 first()
                
                if status and status.invoice:
                    return status.invoice
                return None

            # 2. 异步调用
            invoice = await sync_to_async(get_confirmed_invoice)(order.container_number)
            if not invoice:
                continue


            #if not has_items:  # 没有说明是以三个表为准
            receivable_preport = (
                float(invoice.receivable_preport_amount)
                if invoice.receivable_preport_amount is not None
                else 0.0
            )  # 港前提拆
            receivable_pub_warehouse = (
                float(invoice.receivable_wh_public_amount)
                if invoice.receivable_wh_public_amount is not None
                else 0.0
            )  # 库内
            receivable_oth_warehouse = (
                float(invoice.receivable_wh_other_amount)
                if invoice.receivable_wh_other_amount is not None
                else 0.0
            )  # 库内
            receivable_warehouse = receivable_pub_warehouse + receivable_oth_warehouse

            receivable_pub_delivery = (
                float(invoice.receivable_delivery_public_amount)
                if invoice.receivable_delivery_public_amount is not None
                else 0.0
            )  # 派送
            receivable_oth_delivery = (
                float(invoice.receivable_delivery_other_amount)
                if invoice.receivable_delivery_other_amount is not None
                else 0.0
            )  # 派送
            
            
            activation_items_total = await sync_to_async(
                lambda: InvoiceItemv2.objects.filter(
                    invoice_number=invoice,
                    invoice_type="receivable",
                    item_category="activation_fee",
                ).aggregate(total=Sum('amount'))['total'] or 0
            )()       
            
            combina_extra_items_total = await sync_to_async(
                lambda: InvoiceItemv2.objects.filter(
                    invoice_number=invoice,
                    invoice_type="receivable",
                    item_category="combina_extra_fee",
                ).aggregate(total=Sum('amount'))['total'] or 0
            )()   
            other_fees = activation_items_total + combina_extra_items_total
            receivable_delivery = receivable_pub_delivery + receivable_oth_delivery + other_fees
            
            
            # 查询这个柜子的所有应收账单的赔付费用
            payout_total = await sync_to_async(
                lambda: InvoiceItemv2.objects.filter(
                    invoice_number=invoice,
                    invoice_type="receivable",
                    item_category="payout_fee",
                ).aggregate(total=Sum('amount'))['total'] or 0
            )()   
            payout_fee = float(payout_total)
            # else:
            #     items = await sync_to_async(list)(
            #         InvoiceItemv2.objects.filter(
            #             invoice_number__invoice_number=invoice.invoice_number
            #         )
            #     )
            #     categorized = self.categorize_invoice_items(items)
            #     receivable_preport = categorized["preport_receivable"]  # 港前提拆
            #     receivable_warehouse = categorized["warehouse_fee"]  # 库内
            #     receivable_delivery = categorized["delivery_fee"]  # 派送
            #     other_fees = categorized["other_fees"]

            # 港前应付
            payable_preport = (
                float(invoice.payable_preport_amount)
                if invoice.payable_preport_amount is not None
                else 0.0
            )  
            # 库内应付
            payable_warehouse = (
                float(invoice.payable_warehouse_amount)
                if invoice.payable_warehouse_amount is not None
                else 0.0
            )  
            #派送应付
            payable_delivery = (
                float(invoice.payable_delivery_amount)
                if invoice.payable_delivery_amount is not None
                else 0.0
            )

            total_preport_receivable += receivable_preport 
            total_preport_payable += payable_preport
            # 总收入
            total_income_per_container = (
                receivable_preport
                + receivable_warehouse
                + receivable_delivery
            )
            # 提拆的成本
            total_expense_per_container = payable_preport + payable_warehouse + payable_delivery + payout_fee

            # 柜子的利润
            profit_per_container = (
                total_income_per_container
                - total_expense_per_container
            )
            # 利润率
            profit_margin = (
                (profit_per_container / total_income_per_container * 100)
                if total_income_per_container
                else 0
            )
            # 总收入
            total_income += total_income_per_container
            # 总支出
            total_expense += total_expense_per_container
            # 总利润
            total_profit += profit_per_container
            # 总赔付费用
            total_payout_fee += payout_fee
            # 所有柜子的利润
            profit_values.append(profit_per_container)

            results.append(
                {
                    "container_number": container_number,
                    "customer_name": customer_name,
                    "order_type": order.order_type,
                    "receivable_preport": receivable_preport,
                    "receivable_warehouse": receivable_warehouse,
                    "receivable_delivery": receivable_delivery,
                    "payable_preport": payable_preport,
                    "payable_warehouse": payable_warehouse,
                    "payable_delivery": payable_delivery,
                    "payout_fee": payout_fee,
                    "total_income": total_income_per_container,
                    "total_expense": total_expense_per_container,
                    "profit": profit_per_container,
                    "profit_margin": profit_margin,
                }
            )
        if profit_values and len(profit_values) > 1:
            max_profit = max(profit_values)
            min_profit = min(profit_values)
        else:
            max_profit = min_profit = 0
        # 总利润率
        total_profit_margin = (total_profit / total_income * 100) if total_income else 0
        if total_preport_receivable != 0:
            preport_profit_margin = (
                total_preport_receivable - total_preport_payable
            ) / total_preport_receivable
        else:
            preport_profit_margin = 0
        # 派送利润率
        if receivable_delivery != 0:
            delivery_profit_margin = (receivable_delivery - payable_delivery) / receivable_delivery
        else:
            delivery_profit_margin = 0
        context = {
            "results": results,
            "total_income": total_income,
            "total_expense": total_expense,
            "total_profit": total_profit,
            "total_profit_margin": total_profit_margin,
            "preport_profit_margin": preport_profit_margin,
            "delivery_profit_margin": delivery_profit_margin,
            "customers": customers,
            "warehouse_list": warehouse_list,
            "area_options": self.area_options,
            "max_profit": max_profit,
            "min_profit": min_profit,
            "start_date": start_date,
            "end_date": end_date,
            "date_type": date_type,
        }
        return self.template_profit, context

    def categorize_invoice_items(self, items: Any) -> dict:
        # 定义分类规则（使用正则表达式匹配）
        category_patterns = {
            "preport_receivable": [
                r"滞[港箱]费",
                r"等待费",
                r"等候费",
                r"提拆",
                r"提柜",
                r"车架",
                r"查验费",
                r"超重",
                r"操作费",
                r"拥堵费",
                r"还空",
                r"跑空费",
                r"升降机费",
                r"加急提柜",
                r"预提费",
                r"码头直送",
                r"打托费",
                r"代付手续费",
                r"拖车费",
                r"底盘分离费",
                r"拆柜费",
                r"PNCT",
                r"GD",
                r"NYCT Toll Fee",
                r"SOC",
                r"LA码头直送",
                r"DG",
            ],
            "warehouse_fee": [
                r"FBA",
                r"贴标",
                r"仓储",
                r"仓租",
                r"标签",
                r"覆盖",
                r"拍照",
                r"拍视频",
                r"分拣",
                r"清点",
                r"拣货",
                r"修补",
                r"修复",
                r"销毁",
                r"开封",
                r"打板",
                r"打托",
                r"缠胶",
                r"出库",
                r"拦截",
                r"指定贴标",
                r"内外箱",
                r"托盘标签",
                r"重复操作",
                r"重新打板",
                r"重新打托",
                r"货品清点",
            ],
            "delivery_fee": [
                r"派送",
                r"超[板区仓]",
                r"PO激活",
                r"激活",
                r"提货费",
                r"改派",
                r"加班送仓",
                r"自提",
                r"外配费用",
                r"随仓单费",
                r"MGE3",
                r"GA 30518",
            ],
        }

        # 初始化分类结果
        categorized = {
            "preport_receivable": 0,
            "warehouse_fee": 0,
            "delivery_fee": 0,
            "other_fees": 0,
        }

        for item in items:
            description = item.description.strip()
            amount = item.amount
            # 标记是否已分类
            classified = False

            # 检查每个分类
            for category, patterns in category_patterns.items():
                for pattern in patterns:
                    if re.search(pattern, description, re.IGNORECASE):
                        categorized[category] += amount
                        classified = True
                        break
                if classified:
                    break

            # 未匹配任何分类的项
            if not classified:
                categorized["other_fees"] += amount

        return categorized

    async def handle_order_quantity_get(
        self, request: HttpRequest
    ) -> tuple[str, dict[str, Any]]:
        start_date = request.POST.get("start_date")
        end_date = request.POST.get("end_date")
        today = datetime.today()
        six_months_ago_first_day = (today + relativedelta(months=-6)).replace(day=1)
        last_month_last_day = today + relativedelta(months=-1, day=31)

        start_date = (
            six_months_ago_first_day.strftime("%Y-%m-%d")
            if not start_date
            else start_date
        )
        end_date = (
            last_month_last_day.strftime("%Y-%m-%d") if not end_date else end_date
        )

        customers = await sync_to_async(
            lambda: {"----": None, **{c.zem_name: c.id for c in Customer.objects.all()}}
        )()
        customer_idlist = request.POST.getlist("customer")
        warehouse_list = request.POST.getlist("warehouse")
        order_type = request.POST.get("order_type")
        date_type = request.POST.get("date_type")
        trunc_m = "vessel_id__vessel_eta" if date_type == "eta" else "created_at"

        if order_type == "直送":
            if date_type == "eta":
                criteria = Q(
                    Q(vessel_id__vessel_eta__gte=start_date),
                    Q(vessel_id__vessel_eta__lte=end_date),
                    Q(order_type=order_type),
                )
            else:
                criteria = Q(
                    Q(created_at__gte=start_date),
                    Q(created_at__lte=end_date),
                    Q(order_type=order_type),
                )
        else:
            if date_type == "eta":
                criteria = Q(
                    Q(vessel_id__vessel_eta__gte=start_date),
                    Q(vessel_id__vessel_eta__lte=end_date),
                    ~Q(order_type="直送"),
                )
            else:
                criteria = Q(
                    Q(created_at__gte=start_date),
                    Q(created_at__lte=end_date),
                    ~Q(order_type="直送"),
                )
            if warehouse_list:
                criteria &= Q(
                    retrieval_id__retrieval_destination_area__in=warehouse_list
                )
        if customer_idlist:
            customer_list = await sync_to_async(list)(
                Customer.objects.filter(id__in=customer_idlist).values("zem_name")
            )
            customer_idlist = [item["zem_name"] for item in customer_list]
            criteria &= Q(customer_name__zem_name__in=customer_idlist)
        # 柱状图
        labels, legend, orders = await self._get_bar_chart(criteria, trunc_m)
        # 表格
        table = await self._get_table_chart(criteria, labels, trunc_m)
        warehouse_statistics = await self._get_warehouse_order_quantity(criteria, labels, trunc_m)
        # 饼图
        customer_labels, customer_data, month_labels, month_data = (
            await self._get_pie_chart(criteria, trunc_m)
        )
        # 折线图
        line_chart_data = await self._get_line_chart(criteria, trunc_m)
        context = {
            "area_options": self.area_options,
            "customers": customers,
            "customer_list": customer_idlist,
            "start_date": start_date,
            "end_date": end_date,
            "order_type": order_type,
            "warehouse_list": warehouse_list,
            "labels": labels,
            "orders": orders,
            "legend": legend,
            "table": table,
            "warehouse_statistics": warehouse_statistics,
            "customer_labels": customer_labels,
            "customer_data": customer_data,
            "month_labels": month_labels,
            "month_data": month_data,
            "line_chart_data": line_chart_data,
            "date_type": date_type,
        }

        return self.template_shipment, context

    async def _get_line_chart(self, criteria, truc_m) -> list:
        orders = await sync_to_async(list)(
            Order.objects.select_related("customer_name", "warehouse", "retrieval_id")
            .filter(criteria)
            .annotate(month=TruncMonth(truc_m))  # 将 created_at 截断到月份
            .values("customer_name__zem_name", "month")
            .annotate(count=Count("id"))
            .order_by("customer_name__zem_name", "month")
        )
        customer_month_orders = defaultdict(lambda: defaultdict(int))
        for order in orders:
            customer = order["customer_name__zem_name"]
            month = order["month"].strftime("%Y年%m月")  # 格式化月份
            customer_month_orders[customer][month] += order["count"]

        # 获取所有月份
        all_months = sorted(
            set(
                month
                for customer in customer_month_orders
                for month in customer_month_orders[customer]
            )
        )

        # 构建折线图数据
        line_chart_data = {"labels": all_months, "datasets": []}  # 横轴：所有月份

        # 为每个客户生成一条线
        for i, (customer, month_orders) in enumerate(customer_month_orders.items()):
            data = [month_orders.get(month, 0) for month in all_months]
            line_chart_data["datasets"].append(
                {
                    "label": customer,
                    "data": data,
                    "borderColor": f"#{random.randint(0, 0xFFFFFF):06x}",
                    "fill": False,
                }
            )

        line_chart_data_json = json.dumps(line_chart_data)
        return line_chart_data_json

    async def _get_pie_chart(self, criteria, truc_m) -> list:
        orders = await sync_to_async(list)(
            Order.objects.select_related("customer_name", "warehouse", "retrieval_id")
            .filter(criteria)
            .annotate(month=TruncMonth(truc_m))  # 将 created_at 截断到月份
            .values("customer_name__zem_name", "month")
            .annotate(count=Count("id"))
            .order_by("customer_name__zem_name", "month")
        )
        # 以客户为分类处理订单
        customer_orders = defaultdict(int)
        for order in orders:
            customer_orders[order["customer_name__zem_name"]] += order["count"]
        customer_labels = list(customer_orders.keys())
        customer_data = list(customer_orders.values())

        # 以月份为分类处理订单
        month_orders = defaultdict(int)
        for order in orders:
            month_key = order["month"].strftime("%Y年%m月")
            month_orders[month_key] += order["count"]
        month_labels = list(month_orders.keys())
        month_data = list(month_orders.values())
        return [customer_labels, customer_data, month_labels, month_data]

    async def _get_bar_chart(self, criteria, truc_m) -> list:
        order_list = await sync_to_async(list)(
            Order.objects.select_related("customer_name", "warehouse", "retrieval_id")
            .filter(criteria)
            .annotate(month=TruncMonth(truc_m))  # 将 created_at 截断到月份
            .values("month")
            .annotate(count=Count("id"))
            .order_by("month")
        )
        labels = [order["month"].strftime("%Y年%m月") for order in order_list]
        if not labels:
            return None, None, None
        legend = [
            int((labels[0][5:7]).lstrip("0")),
            int((labels[-1][5:7]).lstrip("0")),
        ]
        orders = [order["count"] for order in order_list]
        return labels, legend, orders

    async def _get_table_chart(self, criteria, direct_labels, truc_m) -> list:
        orders = await sync_to_async(list)(
            Order.objects.select_related("customer_name", "warehouse", "retrieval_id")
            .filter(criteria)
            .annotate(month=TruncMonth(truc_m))  # 将 created_at 截断到月份
            .values("customer_name__zem_name", "month")
            .annotate(count=Count("id"))
            .order_by("customer_name__zem_name", "month")
        )
        return self._format_order_quantity_table(orders, direct_labels)

    async def _get_warehouse_order_quantity(self, criteria, labels, trunc_m):
        # Aggregate once for all three warehouses, using exactly the main query's filters.
        rows = await sync_to_async(list)(
            Order.objects.filter(criteria).annotate(month=TruncMonth(trunc_m))
            .values("retrieval_id__retrieval_destination_area", "customer_name__zem_name", "month")
            .annotate(count=Count("id")).order_by("customer_name__zem_name", "month")
        )
        groups = {warehouse: [] for warehouse in self.area_options}
        totals = dict.fromkeys(groups, 0)
        unassigned_total = 0
        for row in rows:
            warehouse = row["retrieval_id__retrieval_destination_area"]
            if warehouse in groups:
                groups[warehouse].append(row)
                totals[warehouse] += row["count"]
            else:
                unassigned_total += row["count"]
        return {
            "tables": {warehouse: self._format_order_quantity_table(records, labels)
                       for warehouse, records in groups.items()},
            "totals": totals, "unassigned_total": unassigned_total,
        }

    @staticmethod
    def _format_order_quantity_table(orders, direct_labels):
        d_orders = {}
        for item in orders:
            customer_name = item["customer_name__zem_name"]
            month_str = item["month"].strftime("%Y年%m月")
            count = item["count"]
            if customer_name not in d_orders:
                d_orders[customer_name] = {}
            d_orders[customer_name][month_str] = count
        # 填充缺失的月份
        for customer_name, data in d_orders.items():
            for month in direct_labels or []:
                if month not in data:
                    data[month] = 0

        for k, v in d_orders.items():
            max_value = max(v.values(), default=0)  # 每个客户的订单量最大值
            previous_value = None
            for month, current_value in sorted(v.items()):
                if previous_value is not None:  # 非首列
                    if previous_value == current_value:
                        growth_percentage = 0
                    else:
                        if previous_value == 0:
                            if current_value > 0:
                                growth_percentage = "+"
                            else:
                                growth_percentage = "异常"
                        else:
                            if current_value == 0:
                                growth_percentage = "-"
                            else:
                                growth_percentage = np.round(
                                    (current_value - previous_value)
                                    / previous_value
                                    * 100,
                                    2,
                                )
                    is_max = 1 if current_value == max_value else 0
                    d_orders[k][month] = [current_value, growth_percentage, is_max]
                    previous_value = current_value
                else:
                    is_max = 1 if current_value == max_value else 0
                    d_orders[k][month] = [current_value, 0, is_max]
                    previous_value = current_value
        return d_orders

    async def _validate_user_group(self, user: User) -> bool:
        is_staff = await sync_to_async(lambda: user.is_staff)()
        if is_staff:
            return True
        return await sync_to_async(
            lambda: user.groups.filter(name="leaders").exists()
        )()

    async def _validate_user_manage(self, user: User) -> bool:
        is_staff = await sync_to_async(lambda: user.is_staff)()
        if is_staff:
            return True
        return await sync_to_async(
            lambda: user.groups.filter(name="history_search").exists()
        )()

    async def _validate_user_profit(self, user: User) -> bool:
        is_staff = await sync_to_async(lambda: user.is_staff)()
        if is_staff:
            return True
        return await sync_to_async(
            lambda: user.groups.filter(name="order_profit").exists()
        )()

    async def handle_shipment_binding_log_query(
        self, request: HttpRequest
    ) -> tuple[str, dict[str, Any]]:
        """处理 ShipmentBindingLog 查询"""
        # 获取查询参数
        start_date = request.POST.get("start_date")
        end_date = request.POST.get("end_date")
        shipment_batch_number = request.POST.get("shipment_batch_number", "").strip()
        po_id = request.POST.get("po_id", "").strip()
        container_number = request.POST.get("container_number", "").strip()
        destination = request.POST.get("destination", "").strip()
        
        # 设置默认时间范围：过去一个月到今天
        today = datetime.today()
        one_month_ago = today - timedelta(days=30)
        
        if not start_date:
            start_date = one_month_ago.strftime("%Y-%m-%d")
        if not end_date:
            end_date = today.strftime("%Y-%m-%d")
        
        # 构建查询条件
        criteria = Q()
        
        # 时间范围筛选（柜号或仓点有值时跳过）
        if not shipment_batch_number or not destination or not po_id:
            start_datetime = datetime.strptime(start_date, "%Y-%m-%d")
            end_datetime = datetime.strptime(end_date, "%Y-%m-%d") + timedelta(days=1)
            criteria &= Q(operation_time_beijing__gte=start_datetime)
            criteria &= Q(operation_time_beijing__lt=end_datetime)
        
        # Shipment批次号筛选
        if shipment_batch_number:
            criteria &= Q(shipment_batch_number__icontains=shipment_batch_number)
        
        # PO_ID筛选
        if po_id:
            criteria &= Q(po_id__icontains=po_id)
        
        # 柜号筛选
        if container_number:
            criteria &= Q(container_number__icontains=container_number)
        
        # 仓点筛选
        if destination:
            criteria &= Q(destination__icontains=destination)
        
        # 查询记录
        logs = await sync_to_async(list)(
            ShipmentBindingLog.objects.select_related("operator")
            .filter(criteria)
            .order_by("-operation_time_utc")
        )
        
        # 准备返回数据
        context = {
            "logs": logs,
            "start_date": start_date,
            "end_date": end_date,
            "shipment_batch_number": shipment_batch_number,
            "po_id": po_id,
            "container_number": container_number,
            "destination": destination,
        }
        
        return self.template_shipment_binding_log, context
