
##-----------------------------------------------------------------------------
##
## (c) Copyright 2020-2026 Advanced Micro Devices, Inc. All rights reserved.
##
## This file contains confidential and proprietary information
## of AMD and is protected under U.S. and
## international copyright and other intellectual property
## laws.
##
## DISCLAIMER
## This disclaimer is not a license and does not grant any
## rights to the materials distributed herewith. Except as
## otherwise provided in a valid license issued to you by
## AMD, and to the maximum extent permitted by applicable
## law: (1) THESE MATERIALS ARE MADE AVAILABLE "AS IS" AND
## WITH ALL FAULTS, AND AMD HEREBY DISCLAIMS ALL WARRANTIES
## AND CONDITIONS, EXPRESS, IMPLIED, OR STATUTORY, INCLUDING
## BUT NOT LIMITED TO WARRANTIES OF MERCHANTABILITY, NON-
## INFRINGEMENT, OR FITNESS FOR ANY PARTICULAR PURPOSE; and
## (2) AMD shall not be liable (whether in contract or tort,
## including negligence, or under any other theory of
## liability) for any loss or damage of any kind or nature
## related to, arising under or in connection with these
## materials, including for any direct, or any indirect,
## special, incidental, or consequential loss or damage
## (including loss of data, profits, goodwill, or any type of
## loss or damage suffered as a result of any action brought
## by a third party) even if such damage or loss was
## reasonably foreseeable or AMD had been advised of the
## possibility of the same.
##
## CRITICAL APPLICATIONS
## AMD products are not designed or intended to be fail-
## safe, or for use in any application requiring fail-safe
## performance, such as life-support or safety devices or
## systems, Class III medical devices, nuclear facilities,
## applications related to the deployment of airbags, or any
## other applications that could lead to death, personal
## injury, or severe property or environmental damage
## (individually and collectively, "Critical
## Applications"). Customer assumes the sole risk and
## liability of any use of AMD products in Critical
## Applications, subject only to applicable laws and
## regulations governing limitations on product liability.
##
## THIS COPYRIGHT NOTICE AND DISCLAIMER MUST BE RETAINED AS
## PART OF THIS FILE AT ALL TIMES.
##
##-----------------------------------------------------------------------------
##
## Project    : PCI Express DMA 
## File       : pcie_qdma_pcie4_uscaleplus_ip.xdc
## Version    : 5.1
##-----------------------------------------------------------------------------
#
# SXX
# false
# false
###############################################################################
# User Time Names / User Time Groups / Time Specs
###############################################################################

###############################################################################
# User Physical Constraints
###############################################################################


###############################################################################
# Pinout and Related I/O Constraints
###############################################################################
#
# Transceiver instance placement.  This constraint selects the
# transceivers to be used, which also dictates the pinout for the
# transmit and receive differential pairs.  Please refer to the
# Virtex-7 GT Transceiver User Guide (UG) for more information.
#
###############################################################################

###############################################################################
#
# PCI Express Block placement. This constraint selects the PCI Express
# Block to be used.
#
###############################################################################

###############################################################################
#
# Buffer (BRAM) Placement Constraints
#
###############################################################################

###############################################################################
# Timing Constraints
###############################################################################
#
#
###############################################################################
# Physical Constraints
###############################################################################
#
#create_clock -period 10 [get_ports sys_clk]
#create_clock -period 10 [get_ports sys_clk_gt]
#

set_property BLOCK_SYNTH.STRATEGY {DEFAULT} [get_cells -hier -filter {NAME =~ *rc_new}]
set_property BLOCK_SYNTH.EXTRACT_PARTITION 0 [get_cells -hier -filter {NAME =~ *rc_new}]
set_property BLOCK_SYNTH.FLATTEN_INSIDE_PARTITION 1 [get_cells -hier -filter {NAME =~ *rc_new}]
##set_property BLOCK_SYNTH.STRATEGY {DEFAULT} [get_cells -hier -filter {NAME =~ *dma5_pcie_rc}]
##set_property BLOCK_SYNTH.EXTRACT_PARTITION 0 [get_cells -hier -filter {NAME =~ *dma5_pcie_rc}]
##set_property BLOCK_SYNTH.FLATTEN_INSIDE_PARTITION 1 [get_cells -hier -filter {NAME =~ *dma5_pcie_rc}]

set_property BLOCK_SYNTH.STRATEGY {DEFAULT} [get_cells -hier -filter {NAME =~ *dma_pcie_rq}]
set_property BLOCK_SYNTH.EXTRACT_PARTITION 0 [get_cells -hier -filter {NAME =~ *dma_pcie_rq}]
set_property BLOCK_SYNTH.FLATTEN_INSIDE_PARTITION 1 [get_cells -hier -filter {NAME =~ *dma_pcie_rq}]
set_property EXTRACT_ENABLE 0 [get_cells -hier -filter {NAME =~ *axi4mm_round_robin_wait/mask_reg[*]}]
set_property EXTRACT_RESET  0 [get_cells -hier -filter {NAME =~ *axi4mm_round_robin_wait/mask_reg[*]}]

#---------------------- Adding REQP waivers for IP level constraints --------------------------------#

create_waiver -type DRC -id {REQP-1839} -scope -internal -tags "1167390" -user "qdma" -desc "DRC expects synchronous pins to be provided to BRAM inputs. Since synchronization is present one stage before, it is safe to ignore" -objects [get_cells -hierarchical -filter {NAME =~ {*rtl_wrapper_inst/dma_wrapper/dma_top*.mem_reg*} && PRIMITIVE_TYPE =~ {*BRAM*}}]

create_waiver -type DRC -id {REQP-1840} -scope -internal -tags "1167390" -user "qdma" -desc "DRC expects synchronous pins to be provided to BRAM inputs. Since synchronization is present one stage before, it is safe to ignore" -objects [list [get_cells -hierarchical -filter {NAME =~ {*rtl_wrapper_inst/dma_wrapper/dma_top*sram_reg_bram_0}}] [get_cells -hierarchical -filter {NAME =~ {*rtl_wrapper_inst/ram_top/*.mem_reg*} && PRIMITIVE_TYPE =~ {*BRAM*}}] [get_cells -hierarchical -filter {NAME =~ {*rtl_wrapper_inst/dma_wrapper/dma_top*.mem_reg*} && PRIMITIVE_TYPE =~ {*BRAM*}}]]

###############################################################################
# End
###############################################################################
